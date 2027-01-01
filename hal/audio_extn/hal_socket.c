/*
 * Copyright (C) 2027 The LineageOS Project
 *
 * SPDX-License-Identifier: Apache-2.0
 */

/*
 * Server for audio_hw_socket, which Xiaomi's libmisoundfx sends its DSP
 * calibration to. The protocol is the one of the stock audio HAL.
 */

#define LOG_TAG "audio_hw_socket"

#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cutils/sockets.h>
#include <cutils/str_parms.h>
#include <log/log.h>

#include "audio_hw.h"
#include "audio_extn.h"
#include "platform_api.h"

#define SOCKET_NAME "audio_hw_socket"
#define MAX_CLIENTS 3

/* data holds the cal_* key-value pairs of set_parameters(), len bytes of them */
#define CMD_SET_PARAMETERS 18

struct request {
    uint32_t cmd;
    uint32_t len;
    char data[256];
};

enum { FD_EXIT, FD_SERVER, FD_CLIENT, FD_COUNT = FD_CLIENT + MAX_CLIENTS };

static struct {
    struct audio_device *adev;
    pthread_t thread;
    int exit_fd;
    int server_fd;
    bool running;
} ctx = { .exit_fd = -1, .server_fd = -1 };

static bool handle_request(struct request *req, ssize_t size)
{
    struct str_parms *parms;
    bool is_cal;

    if (size != sizeof(*req)) {
        ALOGE("%s: bad request size %d", __func__, (int)size);
        return false;
    }

    /* Ultrasound proximity, 17, isn't supported by this HAL */
    if (req->cmd != CMD_SET_PARAMETERS) {
        ALOGW("%s: unsupported command %u", __func__, req->cmd);
        return false;
    }

    if (req->len == 0 || req->len >= sizeof(req->data)) {
        ALOGE("%s: bad data length %u", __func__, req->len);
        return false;
    }
    req->data[req->len] = '\0';

    parms = str_parms_create_str(req->data);
    if (!parms)
        return false;

    is_cal = str_parms_has_key(parms, "cal_data");
    if (is_cal) {
        pthread_mutex_lock(&ctx.adev->lock);
        platform_set_parameters(ctx.adev->platform, parms);
        pthread_mutex_unlock(&ctx.adev->lock);
    } else {
        ALOGW("%s: no calibration data", __func__);
    }
    str_parms_destroy(parms);

    return is_cal;
}

/* Returns false once the client is gone. */
static bool handle_client(int fd)
{
    struct request req;
    uint8_t reply[2] = { 0, 0 };
    /* MSG_TRUNC returns the real size of a request that is too long */
    ssize_t size = TEMP_FAILURE_RETRY(recv(fd, &req, sizeof(req), MSG_TRUNC | MSG_DONTWAIT));

    if (size < 0 && errno == EAGAIN)
        return true;
    if (size <= 0)
        return false;

    reply[0] = handle_request(&req, size);
    return TEMP_FAILURE_RETRY(send(fd, reply, sizeof(reply), MSG_NOSIGNAL | MSG_DONTWAIT)) ==
            sizeof(reply);
}

static void add_client(struct pollfd *fds)
{
    int fd = TEMP_FAILURE_RETRY(accept4(fds[FD_SERVER].fd, NULL, NULL, SOCK_CLOEXEC));

    if (fd < 0) {
        ALOGE("%s: accept failed: %s", __func__, strerror(errno));
        return;
    }

    for (int i = FD_CLIENT; i < FD_COUNT; i++) {
        if (fds[i].fd < 0) {
            fds[i].fd = fd;
            return;
        }
    }

    ALOGE("%s: too many clients", __func__);
    close(fd);
}

static void *socket_thread(void *arg __unused)
{
    struct pollfd fds[FD_COUNT];

    for (int i = 0; i < FD_COUNT; i++)
        fds[i] = (struct pollfd) { .fd = -1, .events = POLLIN };
    fds[FD_EXIT].fd = ctx.exit_fd;
    fds[FD_SERVER].fd = ctx.server_fd;

    while (true) {
        if (TEMP_FAILURE_RETRY(poll(fds, FD_COUNT, -1)) < 0) {
            ALOGE("%s: poll failed: %s", __func__, strerror(errno));
            break;
        }

        if (fds[FD_EXIT].revents)
            break;

        for (int i = FD_CLIENT; i < FD_COUNT; i++) {
            if (fds[i].fd >= 0 && fds[i].revents && !handle_client(fds[i].fd)) {
                close(fds[i].fd);
                fds[i].fd = -1;
            }
        }

        if (fds[FD_SERVER].revents & POLLIN) {
            add_client(fds);
        } else if (fds[FD_SERVER].revents) {
            ALOGE("%s: server socket failed", __func__);
            break;
        }
    }

    for (int i = FD_CLIENT; i < FD_COUNT; i++) {
        if (fds[i].fd >= 0)
            close(fds[i].fd);
    }

    return NULL;
}

void audio_extn_hal_socket_init(struct audio_device *adev)
{
    /* init made the socket for the life of the process, so never close it */
    int fd = android_get_control_socket(SOCKET_NAME);
    int ret;

    if (fd < 0 || ctx.running)
        return;

    if (listen(fd, MAX_CLIENTS) < 0) {
        ALOGE("%s: listen failed: %s", __func__, strerror(errno));
        return;
    }

    ctx.exit_fd = eventfd(0, EFD_CLOEXEC);
    if (ctx.exit_fd < 0) {
        ALOGE("%s: eventfd failed: %s", __func__, strerror(errno));
        return;
    }

    ctx.adev = adev;
    ctx.server_fd = fd;
    ret = pthread_create(&ctx.thread, NULL, socket_thread, NULL);
    if (ret != 0) {
        ALOGE("%s: pthread_create failed: %s", __func__, strerror(ret));
        close(ctx.exit_fd);
        ctx.exit_fd = -1;
        return;
    }
    pthread_setname_np(ctx.thread, SOCKET_NAME);
    ctx.running = true;
}

void audio_extn_hal_socket_deinit()
{
    if (!ctx.running)
        return;

    eventfd_write(ctx.exit_fd, 1);
    pthread_join(ctx.thread, NULL);
    close(ctx.exit_fd);
    ctx.exit_fd = -1;
    ctx.adev = NULL;
    ctx.running = false;
}
