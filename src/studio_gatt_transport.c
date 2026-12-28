/*
 * Copyright (c) 2024 The ZMK Contributors
 *
 * SPDX-License-Identifier: MIT
 *
 * ZMK Studio RPC over BLE that never blocks the system work queue.
 *
 * Based on app/src/studio/gatt_rpc_transport.c from ZMK main. The version in the
 * firmware fork sizes its packets by the link-layer data length (69 bytes) instead
 * of the ATT MTU (65, so 62 bytes of payload). Every full packet is then rejected,
 * and each one sleeps for about a second on the system work queue, which also
 * handles key presses: the keyboard freezes while the keymap is being read.
 *
 * Here, one indication is in flight at a time, the next is sent when the host
 * confirms it, and packets are sized by the negotiated ATT MTU.
 */

#include <string.h>
#include <sys/types.h>

#include <zephyr/kernel.h>
#include <zephyr/bluetooth/gatt.h>
#include <zephyr/bluetooth/uuid.h>
#include <zephyr/sys/ring_buffer.h>
#include <zephyr/sys/util.h>

#include <zmk/ble.h>
#include <zmk/event_manager.h>
#include <zmk/events/ble_active_profile_changed.h>
#include <zmk/studio/core.h>
#include <zmk/studio/rpc.h>

#include <zephyr/logging/log.h>
LOG_MODULE_DECLARE(zmk_studio, CONFIG_ZMK_STUDIO_LOG_LEVEL);

/* Same UUIDs as app/src/studio/uuid.h */
#define STUDIO_UUID(num) BT_UUID_128_ENCODE(num, 0x0196, 0x6107, 0xc967, 0xc5cfb1c2482a)
#define STUDIO_SERVICE_UUID STUDIO_UUID(0x00000000)
#define STUDIO_RPC_CHRC_UUID STUDIO_UUID(0x00000001)

#define ATT_INDICATE_OVERHEAD 3 /* opcode + attribute handle */
#define ATT_DEFAULT_PAYLOAD 20  /* minimum BLE ATT MTU (23) - overhead */
#define MAX_PAYLOAD (CONFIG_BT_L2CAP_TX_MTU - ATT_INDICATE_OVERHEAD)

BUILD_ASSERT(CONFIG_ZMK_STUDIO_RPC_TX_BUF_SIZE >= MAX_PAYLOAD,
             "Studio TX buffer must hold at least one full packet");

static bool handling_rx = false;

static K_SEM_DEFINE(indicate_sem, 1, 1);
static uint8_t indicate_buffer[MAX_PAYLOAD];

static void rpc_ccc_cfg_changed(const struct bt_gatt_attr *attr, uint16_t value) {
    ARG_UNUSED(attr);

    bool enabled = (value == BT_GATT_CCC_INDICATE);

    LOG_INF("RPC indications %s", enabled ? "enabled" : "disabled");

#if CONFIG_ZMK_STUDIO_TRANSPORT_BLE_PREF_LATENCY < CONFIG_BT_PERIPHERAL_PREF_LATENCY
    struct bt_conn *conn = zmk_ble_active_profile_conn();
    if (conn) {
        uint16_t latency = enabled ? CONFIG_ZMK_STUDIO_TRANSPORT_BLE_PREF_LATENCY
                                   : CONFIG_BT_PERIPHERAL_PREF_LATENCY;

        int ret = bt_conn_le_param_update(
            conn,
            BT_LE_CONN_PARAM(CONFIG_BT_PERIPHERAL_PREF_MIN_INT, CONFIG_BT_PERIPHERAL_PREF_MAX_INT,
                             latency, CONFIG_BT_PERIPHERAL_PREF_TIMEOUT));
        if (ret < 0) {
            LOG_WRN("Failed to request lower latency while studio is active (%d)", ret);
        }

        bt_conn_unref(conn);
    }
#endif
}

static ssize_t read_rpc_resp(struct bt_conn *conn, const struct bt_gatt_attr *attr, void *buf,
                             uint16_t len, uint16_t offset) {
    return 0;
}

static ssize_t write_rpc_req(struct bt_conn *conn, const struct bt_gatt_attr *attr, const void *buf,
                             uint16_t len, uint16_t offset, uint8_t flags) {
    if (!handling_rx) {
        return len;
    }

    /* Never wait for space here: this runs on the Bluetooth receive thread. */
    struct ring_buf *rx_buf = zmk_rpc_get_rx_buf();
    if (ring_buf_space_get(rx_buf) < len) {
        LOG_WRN("Studio request of %u bytes does not fit, rejecting", len);
        return BT_GATT_ERR(BT_ATT_ERR_INSUFFICIENT_RESOURCES);
    }

    ring_buf_put(rx_buf, buf, len);
    zmk_rpc_rx_notify();

    return len;
}

BT_GATT_SERVICE_DEFINE(
    rpc_interface, BT_GATT_PRIMARY_SERVICE(BT_UUID_DECLARE_128(STUDIO_SERVICE_UUID)),
    BT_GATT_CHARACTERISTIC(BT_UUID_DECLARE_128(STUDIO_RPC_CHRC_UUID),
                           BT_GATT_CHRC_WRITE | BT_GATT_CHRC_READ | BT_GATT_CHRC_INDICATE,
                           BT_GATT_PERM_READ_ENCRYPT | BT_GATT_PERM_WRITE_ENCRYPT, read_rpc_resp,
                           write_rpc_req, NULL),
    BT_GATT_CCC(rpc_ccc_cfg_changed, BT_GATT_PERM_READ_ENCRYPT | BT_GATT_PERM_WRITE_ENCRYPT));

static uint16_t payload_size(struct bt_conn *conn) {
    uint16_t mtu = bt_gatt_get_mtu(conn);

    if (mtu <= ATT_INDICATE_OVERHEAD) {
        return ATT_DEFAULT_PAYLOAD;
    }

    return MIN(mtu - ATT_INDICATE_OVERHEAD, MAX_PAYLOAD);
}

static void indicate_cb(struct bt_conn *conn, struct bt_gatt_indicate_params *params, uint8_t err);

static struct bt_gatt_indicate_params indicate_params = {
    .attr = &rpc_interface.attrs[1],
    .data = indicate_buffer,
    .func = indicate_cb,
};

/* Sends at most one packet and returns. indicate_cb() queues the next one. */
static void send_next_packet(struct k_work *work) {
    struct ring_buf *tx_buf = zmk_rpc_get_tx_buf();
    struct bt_conn *conn = zmk_ble_active_profile_conn();

    if (!conn) {
        LOG_WRN("No active connection for queued data, dropping");
        ring_buf_reset(tx_buf);
        return;
    }

    if (ring_buf_is_empty(tx_buf) || k_sem_take(&indicate_sem, K_NO_WAIT) < 0) {
        goto exit;
    }

    indicate_params.len = ring_buf_get(tx_buf, indicate_buffer, payload_size(conn));

    int err = bt_gatt_indicate(conn, &indicate_params);
    if (err < 0) {
        LOG_WRN("Failed to send the response (%d), dropping it", err);
        ring_buf_reset(tx_buf);
        k_sem_give(&indicate_sem);
    }

exit:
    bt_conn_unref(conn);
}

static K_WORK_DEFINE(send_work, send_next_packet);

static void indicate_cb(struct bt_conn *conn, struct bt_gatt_indicate_params *params, uint8_t err) {
    k_sem_give(&indicate_sem);
    k_work_submit(&send_work);
}

static void gatt_tx_notify(struct ring_buf *tx_buf, size_t added, bool msg_done, void *user_data) {
    /* Send once the message is complete or the buffer is full. A full buffer must always
     * trigger a send, because the RPC thread waits for space. */
    if (msg_done || ring_buf_space_get(tx_buf) == 0) {
        k_work_submit(&send_work);
    }
}

static int gatt_start_rx(void) {
    handling_rx = true;
    return 0;
}

static int gatt_stop_rx(void) {
    handling_rx = false;
    return 0;
}

ZMK_RPC_TRANSPORT(gatt, ZMK_TRANSPORT_BLE, gatt_start_rx, gatt_stop_rx, NULL, gatt_tx_notify);

static int gatt_rpc_listener(const zmk_event_t *eh) {
#if IS_ENABLED(CONFIG_ZMK_STUDIO_LOCK_ON_DISCONNECT)
    struct bt_conn *conn = zmk_ble_active_profile_conn();

    if (!conn) {
        zmk_studio_core_lock();
    } else {
        bt_conn_unref(conn);
    }
#endif

    return ZMK_EV_EVENT_BUBBLE;
}

ZMK_LISTENER(gatt_rpc_listener, gatt_rpc_listener);
ZMK_SUBSCRIPTION(gatt_rpc_listener, zmk_ble_active_profile_changed);
