#include "transport.h"
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#ifndef VSND_CARD_HOST_TEST
#include <snd/audio_driver.h>
#endif
#include "vsnd_thread.h"

struct vsnd_capture;
int vsnd_capture_register(ado_card_t *card, struct vsnd_transport *transport,
                          uint32_t stream_id, const struct vsnd_pcm_info *offer,
                          struct vsnd_capture **out) __attribute__((weak));
void vsnd_capture_quiesce(struct vsnd_capture *capture) __attribute__((weak));
void vsnd_capture_destroy(struct vsnd_capture *capture, bool device_reset) __attribute__((weak));
void vsnd_capture_wake(struct vsnd_capture *capture) __attribute__((weak));
int vsnd_mixer_register(ado_card_t *card, ado_pcm_t *playback) __attribute__((weak));

int vsnd_play_register(HW_CONTEXT_T *hw, ado_card_t *card, struct vsnd_transport *transport,
                       pthread_mutex_t *lock, uint32_t id, const struct vsnd_pcm_info *offer,
                       struct pcm_subchn_context **out);
void vsnd_play_wake(struct pcm_subchn_context *play);
void vsnd_play_quiesce(struct pcm_subchn_context *play);
void vsnd_play_destroy(struct pcm_subchn_context *play);
ado_pcm_t *vsnd_play_pcm(struct pcm_subchn_context *play);

struct pcm_offer_reply {
    struct vsnd_hdr status;
    struct vsnd_pcm_info offer;
};

/* Virtio 1.2 5.14.5.1: the event queue holds empty buffers the device can write events into. */
enum { VSND_EVENT_SLOTS = 8 };

struct control_buffer {
    union {
        struct vsnd_query query;
        struct vsnd_pcm_set_params params;
    } request;
    struct pcm_offer_reply reply;
    struct vsnd_event events[VSND_EVENT_SLOTS];
};

struct hw_context {
    struct vsnd_transport *transport;
    struct hw_context *next;
    struct pcm_subchn_context *playback;
    struct vsnd_capture *capture;
    struct control_buffer *control;
    uint64_t control_physical;
    pthread_mutex_t lock;
    pthread_mutex_t irq_lock;
    pthread_cond_t control_wake;
    pthread_cond_t stream_wake;
    pthread_t stream_thread;
    atomic_bool closing;
    atomic_bool streams_ready;
    bool control_pending;
    bool irq_attached;
    bool stream_pending;
    bool stream_stopping;
    bool stream_thread_started;
    /* Event queue state; the interrupt thread owns it under irq_lock once attached. */
    unsigned event_slots;
    unsigned events_seen;
    unsigned events_bad;
};

static pthread_mutex_t card_list_lock = PTHREAD_MUTEX_INITIALIZER;
static HW_CONTEXT_T *card_list;

static HW_CONTEXT_T *card_for_transport(struct vsnd_transport *transport)
{
    pthread_mutex_lock(&card_list_lock);
    HW_CONTEXT_T *hw = card_list;
    while (hw && hw->transport != transport)
        hw = hw->next;
    pthread_mutex_unlock(&card_list_lock);
    return hw;
}

pthread_mutex_t *vsnd_card_transport_mutex(struct vsnd_transport *transport)
{
    HW_CONTEXT_T *hw = card_for_transport(transport);
    return hw ? &hw->lock : NULL;
}

struct pcm_subchn_context *vsnd_card_playback(HW_CONTEXT_T *hw)
{
    return hw->playback;
}

static int wait_control(HW_CONTEXT_T *hw, const struct timespec *deadline,
                        void **cookie, uint32_t *written)
{
    const struct timespec poll = { .tv_nsec = 1000000 };
    int error;
    pthread_mutex_lock(&hw->irq_lock);
    while ((error = vsnd_used(hw->transport, VSND_CONTROLQ, cookie, written)) == EAGAIN) {
        struct timespec now;
        if (clock_gettime(CLOCK_MONOTONIC, &now) == -1) {
            error = errno;
            break;
        }
        if (now.tv_sec > deadline->tv_sec ||
            (now.tv_sec == deadline->tv_sec && now.tv_nsec >= deadline->tv_nsec)) {
            error = ETIMEDOUT;
            break;
        }
        if (hw->irq_attached) {
            /* The wait releases irq_lock. The pulse thread never takes a stream lock. */
            error = pthread_cond_clockwait(&hw->control_wake, &hw->irq_lock,
                                           CLOCK_MONOTONIC, deadline);
            if (error && error != ETIMEDOUT)
                break;
        } else {
            /* Teardown can still send commands after the interrupt is detached. */
            pthread_mutex_unlock(&hw->irq_lock);
            nanosleep(&poll, NULL);
            pthread_mutex_lock(&hw->irq_lock);
        }
    }
    pthread_mutex_unlock(&hw->irq_lock);
    return error;
}

/* The caller serializes control and data queue access with the card lock. */
int vsnd_card_request(HW_CONTEXT_T *hw, const void *request, uint32_t size,
                      void *reply, uint32_t capacity, uint32_t *written)
{
    if (hw->control_pending || atomic_load(&hw->closing) || vsnd_needs_reset(hw->transport))
        return EIO;
    if (size > sizeof hw->control->request || capacity > sizeof hw->control->reply)
        return EINVAL;

    struct timespec deadline;
    if (clock_gettime(CLOCK_MONOTONIC, &deadline) == -1)
        return errno;
    ++deadline.tv_sec;
    memcpy(&hw->control->request, request, size);
    memset(&hw->control->reply, 0, capacity);
    const struct vsnd_segment segments[] = {
        { hw->control_physical + offsetof(struct control_buffer, request), size, false },
        { hw->control_physical + offsetof(struct control_buffer, reply), capacity, true }
    };
    int error = vsnd_add(hw->transport, VSND_CONTROLQ, segments, 2, hw->control);
    if (error)
        return error;
    hw->control_pending = true;
    error = vsnd_notify(hw->transport, VSND_CONTROLQ);
    if (error)
        return error;

    void *cookie;
    error = wait_control(hw, &deadline, &cookie, written);
    if (error)
        return error;
    if (cookie != hw->control)
        return EPROTO;
    hw->control_pending = false;
    if (*written < sizeof(struct vsnd_hdr) || *written > capacity)
        return EPROTO;
    memcpy(reply, &hw->control->reply, capacity);
    return 0;
}

/* Capture holds the transport lock through the reply. */
int vsnd_card_pcm_control(struct vsnd_transport *transport, uint32_t stream,
                          enum vsnd_request code, const struct vsnd_params *params)
{
    HW_CONTEXT_T *hw = card_for_transport(transport);
    if (!hw)
        return ENODEV;

    union {
        struct vsnd_pcm_set_params params;
        struct vsnd_pcm_hdr control;
    } request;
    uint32_t size;
    int error;
    if (code == VSND_PCM_SET_PARAMS) {
        size = sizeof request.params;
        error = vsnd_build_params(&request.params, stream, params);
    } else {
        size = sizeof request.control;
        error = vsnd_build_control(&request.control, code, stream);
    }
    struct vsnd_hdr reply;
    uint32_t written;
    if (!error)
        error = vsnd_card_request(hw, &request, size, &reply, sizeof reply, &written);
    if (!error)
        error = vsnd_parse_status(&reply, written);
    return error;
}

static int start_queues(HW_CONTEXT_T *hw)
{
    const uint16_t minimum[] = { 2, 1, 6, 3 };
    for (enum vsnd_queue q = VSND_CONTROLQ; q <= VSND_RXQ; ++q) {
        uint16_t actual;
        int error = vsnd_make_queue(hw->transport, q, 16, &actual);
        if (error)
            return error;
        if (actual < minimum[q])
            return ENOSPC;
        if (q == VSND_EVENTQ)
            hw->event_slots = actual < VSND_EVENT_SLOTS ? actual : VSND_EVENT_SLOTS;
    }
    return vsnd_ready(hw->transport);
}

static int post_event(HW_CONTEXT_T *hw, unsigned slot)
{
    memset(&hw->control->events[slot], 0, sizeof hw->control->events[slot]);
    const struct vsnd_segment segment = {
        hw->control_physical + offsetof(struct control_buffer, events) +
            slot * sizeof hw->control->events[0],
        sizeof hw->control->events[0], true
    };
    return vsnd_add(hw->transport, VSND_EVENTQ, &segment, 1, &hw->control->events[slot]);
}

/* Fill the event queue once the device is ready. The caller holds irq_lock. */
static int post_events(HW_CONTEXT_T *hw)
{
    for (unsigned slot = 0; slot < hw->event_slots; ++slot) {
        int error = post_event(hw, slot);
        if (error)
            return error;
    }
    return vsnd_notify(hw->transport, VSND_EVENTQ);
}

/* Read each event the device wrote and give its buffer back. The caller holds irq_lock.
 * No stream depends on events: playback and capture follow their own used rings. */
static void drain_events(HW_CONTEXT_T *hw)
{
    bool returned = false;
    void *cookie;
    uint32_t written;
    while (vsnd_used(hw->transport, VSND_EVENTQ, &cookie, &written) == 0) {
        const struct vsnd_event *first = hw->control->events;
        const struct vsnd_event *event = cookie;
        if (event < first || event >= first + hw->event_slots) {
            ++hw->events_bad;
            continue;
        }
        enum vsnd_event_code code;
        uint32_t data;
        if (vsnd_parse_event(event, written, &code, &data) == 0)
            ++hw->events_seen;
        else
            ++hw->events_bad;
        if (post_event(hw, (unsigned)(event - first)) == 0)
            returned = true;
    }
    if (returned)
        vsnd_notify(hw->transport, VSND_EVENTQ);
}

static int map_control(HW_CONTEXT_T *hw)
{
    const size_t bytes = sizeof *hw->control;
    hw->control = mmap(NULL, bytes, PROT_READ | PROT_WRITE | PROT_NOCACHE,
                       MAP_SHARED | MAP_ANON | MAP_PHYS, NOFD, 0);
    if (hw->control == MAP_FAILED)
        return errno;
    off64_t physical;
    size_t contiguous;
    if (mem_offset64(hw->control, NOFD, bytes, &physical, &contiguous) == -1)
        return errno;
    if (contiguous < bytes)
        return EIO;
    hw->control_physical = physical;
    return 0;
}

static int query_offer(HW_CONTEXT_T *hw, uint32_t id, struct vsnd_pcm_info *offer)
{
    struct vsnd_query query;
    struct pcm_offer_reply reply;
    uint32_t written;
    int error = vsnd_build_query(&query, VSND_PCM_INFO, id, 1);
    if (!error)
        error = vsnd_card_request(hw, &query, sizeof query, &reply, sizeof reply, &written);
    if (error)
        return error;
    /* A device can fill the record while reporting only the status length. */
    if (written != sizeof reply.status && written != sizeof reply)
        return EPROTO;
    const void *records;
    error = vsnd_parse_info(VSND_PCM_INFO, 1, &reply, sizeof reply, &records);
    if (error)
        return error;
    memcpy(offer, records, sizeof *offer);
    if (offer->direction > VSND_INPUT || !offer->channels_min ||
        offer->channels_min > offer->channels_max)
        return EPROTO;
    return 0;
}

static int register_streams(HW_CONTEXT_T *hw, ado_card_t *card, uint32_t streams)
{
    struct vsnd_pcm_info input;
    uint32_t input_id = UINT32_MAX;
    for (uint32_t id = 0; id < streams; ++id) {
        struct vsnd_pcm_info offer;
        pthread_mutex_lock(&hw->lock);
        int error = query_offer(hw, id, &offer);
        pthread_mutex_unlock(&hw->lock);
        if (error)
            return error;
        if (offer.direction == VSND_OUTPUT && !hw->playback) {
            error = vsnd_play_register(hw, card, hw->transport, &hw->lock, id, &offer, &hw->playback);
            if (error && error != ENOTSUP)
                return error;
        } else if (offer.direction == VSND_INPUT && input_id == UINT32_MAX) {
            input = offer;
            input_id = id;
        }
    }
    if (!hw->playback)
        return ENODEV;
    if (input_id != UINT32_MAX && vsnd_capture_register) {
        int error = vsnd_capture_register(card, hw->transport, input_id, &input, &hw->capture);
        /* Capture returns ENOSYS until the card supplies its calls (5-J). Play without it. */
        if (error == ENOSYS) {
            ado_error_fmt("vsnd: capture not joined to the card yet, playback only");
            hw->capture = NULL;
        } else if (error) {
            return error;
        }
    }
    if (vsnd_mixer_register)
        return vsnd_mixer_register(card, vsnd_play_pcm(hw->playback));
    return 0;
}

static int init_irq_waits(HW_CONTEXT_T *hw)
{
    int error = pthread_mutex_init(&hw->irq_lock, NULL);
    if (error)
        return error;
    error = pthread_cond_init(&hw->control_wake, NULL);
    if (!error) {
        error = pthread_cond_init(&hw->stream_wake, NULL);
        if (!error)
            return 0;
        pthread_cond_destroy(&hw->control_wake);
    }
    pthread_mutex_destroy(&hw->irq_lock);
    return error;
}

static void *wake_streams(void *context)
{
    HW_CONTEXT_T *hw = context;
    pthread_mutex_lock(&hw->irq_lock);
    while (!hw->stream_stopping) {
        if (!hw->stream_pending) {
            pthread_cond_wait(&hw->stream_wake, &hw->irq_lock);
            continue;
        }
        hw->stream_pending = false;
        pthread_mutex_unlock(&hw->irq_lock);
        if (hw->capture && vsnd_capture_wake)
            vsnd_capture_wake(hw->capture);
        vsnd_play_wake(hw->playback);
        pthread_mutex_lock(&hw->irq_lock);
    }
    pthread_mutex_unlock(&hw->irq_lock);
    return NULL;
}

static void card_irq(void *context, unsigned causes)
{
    HW_CONTEXT_T *hw = context;
    vsnd_irq_ack(hw->transport, causes);
    if (!(causes & 1u))
        return;
    pthread_mutex_lock(&hw->irq_lock);
    if (hw->irq_attached)
        drain_events(hw);
    pthread_cond_signal(&hw->control_wake);
    /* Stream wakes may need locks held by the caller waiting for a reply. */
    if (atomic_load(&hw->streams_ready)) {
        hw->stream_pending = true;
        pthread_cond_signal(&hw->stream_wake);
    }
    pthread_mutex_unlock(&hw->irq_lock);
}

void dll_version(int *major, int *minor, const char **date)
{
    *major = ADO_MAJOR_VERSION;
    *minor = 1;
    *date = __DATE__;
}

int32_t card_dll_destroy(HW_CONTEXT_T *hw)
{
    if (hw) {
        pthread_mutex_lock(&hw->irq_lock);
        hw->irq_attached = false;
        hw->stream_stopping = true;
        pthread_cond_signal(&hw->control_wake);
        pthread_cond_signal(&hw->stream_wake);
        pthread_mutex_unlock(&hw->irq_lock);
        vsnd_irq_detach(hw->transport);
        if (hw->stream_thread_started)
            pthread_join(hw->stream_thread, NULL);
        vsnd_play_quiesce(hw->playback);
        /* Capture can still send stop and release while control is live. */
        if (hw->capture && vsnd_capture_quiesce)
            vsnd_capture_quiesce(hw->capture);
        atomic_store(&hw->closing, true);
        const bool device_reset = vsnd_reset(hw->transport) == 0;
        pthread_mutex_lock(&card_list_lock);
        HW_CONTEXT_T **link = &card_list;
        while (*link && *link != hw)
            link = &(*link)->next;
        if (*link)
            *link = hw->next;
        pthread_mutex_unlock(&card_list_lock);
        vsnd_close(hw->transport);
        vsnd_play_destroy(hw->playback);
        if (hw->capture && vsnd_capture_destroy)
            vsnd_capture_destroy(hw->capture, device_reset);
        if (hw->control != MAP_FAILED)
            munmap(hw->control, sizeof *hw->control);
        pthread_cond_destroy(&hw->stream_wake);
        pthread_cond_destroy(&hw->control_wake);
        pthread_mutex_destroy(&hw->irq_lock);
        pthread_mutex_destroy(&hw->lock);
        free(hw);
    }
    return 0;
}

int32_t card_dll_init(HW_CONTEXT_T **hwc, ado_card_t *card)
{
    *hwc = NULL;
    struct hw_context *hw = calloc(1, sizeof *hw);
    if (!hw)
        return -1;
    int error = pthread_mutex_init(&hw->lock, NULL);
    if (error) {
        free(hw);
        errno = error;
        return -1;
    }
    error = init_irq_waits(hw);
    if (error) {
        pthread_mutex_destroy(&hw->lock);
        free(hw);
        errno = error;
        return -1;
    }
    atomic_init(&hw->closing, false);
    atomic_init(&hw->streams_ready, false);
    hw->control = MAP_FAILED;

    struct vsnd_counts counts;
    const uint64_t modern = UINT64_C(1) << 32;
    uint64_t accepted = 0;
    const char *stage = "find";
    error = vsnd_find(0, &hw->transport);
    if (!error) {
        pthread_mutex_lock(&card_list_lock);
        hw->next = card_list;
        card_list = hw;
        pthread_mutex_unlock(&card_list_lock);
        stage = "features";
        error = vsnd_features(hw->transport, modern, &accepted);
        if (!error && !(accepted & modern))
            error = ENOTSUP;
    }
    if (!error) {
        stage = "config";
        error = vsnd_config(hw->transport, &counts);
    }
    if (!error) {
        stage = "control buffer";
        error = map_control(hw);
    }
    if (!error) {
        stage = "queues";
        error = start_queues(hw);
    }
    if (!error) {
        /* Attach before the first request can leave a device interrupt pending. */
        stage = "interrupt";
        error = vsnd_irq_attach(hw->transport, card_irq, hw);
        hw->irq_attached = !error;
    }
    if (!error) {
        stage = "event buffers";
        pthread_mutex_lock(&hw->irq_lock);
        error = post_events(hw);
        pthread_mutex_unlock(&hw->irq_lock);
    }
    if (!error) {
        ado_card_set_shortname(card, "Virtio Sound");
        ado_card_set_longname(card, "Virtio Sound PCI", 0);
        *hwc = hw;
        stage = "stream registration";
        error = register_streams(hw, card, counts.streams);
    }
    if (!error) {
        stage = "stream wake";
        error = vsnd_thread_create(&hw->stream_thread, VSND_THREAD_DATA, wake_streams, hw);
        hw->stream_thread_started = !error;
    }
    if (error) {
        ado_error_fmt("vsnd: %s error %d", stage, error);
        *hwc = NULL;
        card_dll_destroy(hw);
        errno = error;
        return -1;
    }
    atomic_store(&hw->streams_ready, true);
    /* Logged before the counts line, which the start up check waits for. */
    slogf(_SLOG_SETCODE(_SLOGC_AUDIO, 0), _SLOG_INFO, "vsnd: event buffers=%u", hw->event_slots);
    slogf(_SLOG_SETCODE(_SLOGC_AUDIO, 0), _SLOG_INFO,
          "vsnd: jacks=%" PRIu32 " streams=%" PRIu32 " chmaps=%" PRIu32,
          counts.jacks, counts.streams, counts.chmaps);
    return 0;
}
