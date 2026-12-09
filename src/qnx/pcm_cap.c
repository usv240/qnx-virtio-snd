#include "transport.h"
#include "vsnd_stream.h"

#include <errno.h>

struct capture_queue {
    struct vsnd_stream stream;
    struct vsnd_transport *transport;
    struct vsnd_pcm_xfer *header;
    struct vsnd_pcm_status *status;
    uint64_t header_pa, samples_pa, status_pa;
    uint64_t ticket;
};

static int capture_submit(struct capture_queue *rx, uint32_t stream, uint32_t offset,
                          uint32_t bytes, uint64_t ticket)
{
    if (rx->ticket)
        return EAGAIN;
    int error = vsnd_build_xfer(rx->header, stream);
    if (error)
        return error;

    *rx->status = (struct vsnd_pcm_status){0};
    const struct vsnd_segment segments[] = {
        { rx->header_pa, sizeof *rx->header, false },
        { rx->samples_pa + offset, bytes, true },
        { rx->status_pa, sizeof *rx->status, true },
    };
    error = vsnd_add(rx->transport, VSND_RXQ, segments,
                     sizeof segments / sizeof segments[0], rx);
    if (!error)
        rx->ticket = ticket;
    return error;
}

static int capture_reap(struct capture_queue *rx)
{
    void *cookie;
    uint32_t written;
    int error = vsnd_used(rx->transport, VSND_RXQ, &cookie, &written);
    if (error)
        return error;
    if (cookie != rx || !rx->ticket)
        return EPROTO;

    const uint64_t ticket = rx->ticket;
    rx->ticket = 0;
    /* A flush can write no audio. Only a full period can advance the ring. */
    enum vsnd_status status = VSND_S_IO_ERR;
    uint32_t latency;
    if (written == rx->stream.params.period_bytes + sizeof *rx->status &&
        vsnd_parse_xfer(rx->status, sizeof *rx->status, &latency) == 0)
        status = VSND_S_OK;
    return vsnd_stream_complete(&rx->stream, ticket, status);
}

#if defined(__QNXNTO__) || defined(VSND_CARD_HOST_TEST)
#include <inttypes.h>
#include <pthread.h>
#ifndef VSND_CARD_HOST_TEST
#include <snd/audio_driver.h>
#endif
#include "vsnd_thread.h"
#include <stdlib.h>
#include <sys/mman.h>
#include <time.h>

/* The card owns the shared control queue and transport lock. The command
 * caller holds that lock through the reply. */
extern pthread_mutex_t *vsnd_card_transport_mutex(struct vsnd_transport *)
    __attribute__((weak));
extern int vsnd_card_pcm_control(struct vsnd_transport *, uint32_t, enum vsnd_request,
                                 const struct vsnd_params *) __attribute__((weak));

enum { CAP_MIN_PERIOD = 64, CAP_MAX_PERIOD = 65536, CAP_MAX_BUFFER = 262144 };

struct capture_records {
    struct vsnd_pcm_xfer header;
    struct vsnd_pcm_status status;
};

struct vsnd_capture {
    struct capture_queue rx;
    ado_card_t *card;
    ado_pcm_t *pcm;
    ado_pcm_cap_t caps;
    ado_pcm_cap_t *registered_caps;
    ado_pcm_subchn_t *subchn;
    struct vsnd_capture *next;
    struct capture_records *records;
    struct vsnd_params params;
    pthread_mutex_t *transport_lock;
    pthread_t pump;
    pthread_mutex_t lock;
    pthread_cond_t wake;
    uint64_t wait_timeouts;
    bool active, closing, wake_pending;
};

static pthread_mutex_t capture_list_lock = PTHREAD_MUTEX_INITIALIZER;
static struct vsnd_capture *capture_list;

static const uint32_t capture_rates[] = {
    [VSND_RATE_8000] = 8000, [VSND_RATE_11025] = 11025, [VSND_RATE_16000] = 16000,
    [VSND_RATE_22050] = 22050, [VSND_RATE_32000] = 32000, [VSND_RATE_44100] = 44100,
    [VSND_RATE_48000] = 48000, [VSND_RATE_64000] = 64000, [VSND_RATE_88200] = 88200,
    [VSND_RATE_96000] = 96000, [VSND_RATE_176400] = 176400, [VSND_RATE_192000] = 192000,
};

/* Call with both the capture lock and the card transport lock held. */
static int cap_command(void *device, uint32_t stream, enum vsnd_request request,
                       const struct vsnd_params *params)
{
    struct vsnd_capture *cap = device;
    int error = vsnd_card_pcm_control(cap->rx.transport, stream, request, params);
    if (error || request != VSND_PCM_RELEASE || !cap->rx.ticket)
        return error;

    /* Release returns the outstanding buffer before its command reply.
     * Discard it even if START never completed. */
    void *cookie;
    uint32_t written;
    error = vsnd_used(cap->rx.transport, VSND_RXQ, &cookie, &written);
    if (error || cookie != &cap->rx)
        return EIO;
    cap->rx.ticket = 0;
    return 0;
}

static int cap_submit(void *device, uint32_t stream, uint32_t offset, uint32_t bytes,
                      uint64_t ticket)
{
    struct vsnd_capture *cap = device;
    return capture_submit(&cap->rx, stream, offset, bytes, ticket);
}

static const struct vsnd_stream_ops capture_ops = {
    .control = cap_command,
    .submit = cap_submit,
};

static int cap_post(struct vsnd_capture *cap)
{
    int error = vsnd_stream_submit(&cap->rx.stream);
    return error ? error : vsnd_notify(cap->rx.transport, VSND_RXQ);
}

static int cap_stop(struct vsnd_capture *cap)
{
    struct vsnd_stream *stream = &cap->rx.stream;
    if (stream->state == VSND_RUNNING)
        slogf(_SLOG_SETCODE(_SLOGC_AUDIO, 0), _SLOG_INFO,
              "vsnd: capture safety waits=%" PRIu64, cap->wait_timeouts);
    cap->active = false;
    if (stream->state == VSND_RUNNING) {
        const int error = vsnd_stream_apply(stream, VSND_STOP, NULL);
        if (error)
            return error;
    }
    if (stream->state == VSND_PREPARED || stream->state == VSND_STOPPED)
        return vsnd_stream_apply(stream, VSND_RELEASE, NULL);
    if (stream->state == VSND_CONFIGURED)
        return vsnd_stream_apply(stream, VSND_RESET, NULL);
    return 0;
}

void vsnd_capture_wake(struct vsnd_capture *cap)
{
    pthread_mutex_lock(&cap->lock);
    if (cap->active && !cap->closing) {
        cap->wake_pending = true;
        pthread_cond_signal(&cap->wake);
    }
    pthread_mutex_unlock(&cap->lock);
}

/* Call with the capture lock held. The latch keeps a wake during a reap. */
static void cap_wait(struct vsnd_capture *cap)
{
    if (cap->wake_pending)
        return;
    const struct vsnd_params *params = &cap->rx.stream.params;
    const uint32_t bytes_per_second = capture_rates[params->rate] *
        params->channels * (params->format == VSND_FMT_S16 ? 2u : 4u);
    const uint64_t second = UINT64_C(1000000000);
    /* Allow a full period to arrive before starting the safety margin. */
    const uint64_t wait_ns = (params->period_bytes * second + bytes_per_second - 1) /
        bytes_per_second + 20000000;
    struct timespec deadline;
    clock_gettime(CLOCK_MONOTONIC, &deadline);
    const uint64_t total_ns = (uint64_t)deadline.tv_nsec + wait_ns;
    deadline.tv_sec += (time_t)(total_ns / second);
    deadline.tv_nsec = (long)(total_ns % second);
    while (cap->active && !cap->closing && !cap->wake_pending) {
        int error = pthread_cond_timedwait(&cap->wake, &cap->lock, &deadline);
        if (error == ETIMEDOUT && !cap->wake_pending && cap->active && !cap->closing)
            ++cap->wait_timeouts;
        if (error)
            break;
    }
}

static void *cap_pump(void *arg)
{
    struct vsnd_capture *cap = arg;
    pthread_mutex_lock(&cap->lock);
    while (!cap->closing) {
        if (!cap->active) {
            pthread_cond_wait(&cap->wake, &cap->lock);
            continue;
        }
        cap_wait(cap);
        if (!cap->active || cap->closing)
            continue;
        cap->wake_pending = false;
        pthread_mutex_unlock(&cap->lock);
        /* Hold the sound channel lock while notifying. The callback may
         * request the current ring position or stop this stream. */
        if (ado_pcm_trylock(cap->pcm, ADO_PCM_CHANNEL_CAPTURE) == EOK) {
            pthread_mutex_lock(&cap->lock);
            ado_pcm_subchn_t *subchn = cap->active && !cap->closing ? cap->subchn : NULL;
            int error = EAGAIN;
            int refill = 0;
            if (subchn) {
                pthread_mutex_lock(cap->transport_lock);
                error = capture_reap(&cap->rx);
                if (!error)
                    refill = cap_post(cap);
                if (refill || (error && error != EAGAIN))
                    cap->active = false;
                pthread_mutex_unlock(cap->transport_lock);
            }
            pthread_mutex_unlock(&cap->lock);
            if (!error)
                dma_interrupt(subchn);
            if (refill || (error && error != EAGAIN))
                ado_pcm_error(subchn, SND_PCM_STATE_XRUN);
            ado_pcm_unlock(cap->pcm, ADO_PCM_CHANNEL_CAPTURE);
        }
        pthread_mutex_lock(&cap->lock);
    }
    pthread_mutex_unlock(&cap->lock);
    return NULL;
}

static struct vsnd_capture *cap_for_subchn(ado_pcm_subchn_t *subchn)
{
    ado_pcm_cap_t *caps = ado_pcm_subchn_caps(subchn);
    pthread_mutex_lock(&capture_list_lock);
    struct vsnd_capture *cap = capture_list;
    while (cap && cap->registered_caps != caps)
        cap = cap->next;
    pthread_mutex_unlock(&capture_list_lock);
    return cap;
}

static int32_t cap_acquire(HW_CONTEXT_T *hw, PCM_SUBCHN_CONTEXT_T **context,
                           ado_pcm_hw_params_t *params, ado_pcm_subchn_t *subchn,
                           uint32_t *why)
{
    (void)hw;
    *context = NULL;
    struct vsnd_capture *cap = cap_for_subchn(subchn);
    *why = ADO_PCM_PARAMS_NO_CHANNEL;
    if (!cap)
        return ENODEV;

    const int32_t voices = params->format.voices;
    if (voices < (int32_t)cap->caps.min_voices || voices > (int32_t)cap->caps.max_voices) {
        *why = ADO_PCM_PARAMS_BAD_VOICES;
        return EINVAL;
    }
    const bool s16 = params->format.format == SND_PCM_FORMAT_S16_LE;
    const bool s32 = params->format.format == SND_PCM_FORMAT_S32_LE;
    const uint64_t format_bit = s16 ? ADO_PCM_FMTBIT_S16_LE : ADO_PCM_FMTBIT_S32_LE;
    if (!params->format.interleave || (!s16 && !s32) || !(cap->caps.formats & format_bit)) {
        *why = ADO_PCM_PARAMS_BAD_FORMAT;
        return EINVAL;
    }
    size_t rate = VSND_RATE_8000;
    while (rate < sizeof capture_rates / sizeof capture_rates[0] &&
           capture_rates[rate] != (uint32_t)params->format.rate)
        ++rate;
    if (rate == sizeof capture_rates / sizeof capture_rates[0] ||
        !(cap->caps.rates & ado_pcm_rate2flag(capture_rates[rate]))) {
        *why = ADO_PCM_PARAMS_BAD_RATE;
        return EINVAL;
    }
    const uint32_t period = params->frag_size;
    const uint32_t frame = (uint32_t)voices * (s16 ? 2 : 4);
    if (period < CAP_MIN_PERIOD || period > CAP_MAX_PERIOD || period % frame ||
        params->nfrags < 2 || params->nfrags > CAP_MAX_BUFFER / period) {
        *why = ADO_PCM_PARAMS_BAD_MODE;
        return EINVAL;
    }

    pthread_mutex_lock(&cap->lock);
    int error = EBUSY;
    if (!cap->subchn && !cap->closing)
        error = ado_subchn_buf_alloc(subchn, params, ADO_BUF_DMA_SAFE);
    if (!error) {
        cap->subchn = subchn;
        cap->rx.samples_pa = params->pcmbuf.phys_addr;
        cap->params = (struct vsnd_params){
            .buffer_bytes = period * params->nfrags, .period_bytes = period,
            .channels = (uint8_t)voices, .format = s16 ? VSND_FMT_S16 : VSND_FMT_S32,
            .rate = (uint8_t)rate,
        };
        *context = (PCM_SUBCHN_CONTEXT_T *)cap;
        *why = 0;
    }
    pthread_mutex_unlock(&cap->lock);
    return error;
}

static int32_t cap_release(HW_CONTEXT_T *hw, PCM_SUBCHN_CONTEXT_T *context)
{
    (void)hw;
    struct vsnd_capture *cap = (struct vsnd_capture *)context;
    pthread_mutex_lock(&cap->lock);
    pthread_mutex_lock(cap->transport_lock);
    int error = cap_stop(cap);
    pthread_mutex_unlock(cap->transport_lock);
    if (!error) {
        ado_subchn_buf_free(cap->subchn);
        cap->subchn = NULL;
    }
    pthread_mutex_unlock(&cap->lock);
    return error;
}

static int32_t cap_prepare(HW_CONTEXT_T *hw, PCM_SUBCHN_CONTEXT_T *context)
{
    (void)hw;
    struct vsnd_capture *cap = (struct vsnd_capture *)context;
    pthread_mutex_lock(&cap->lock);
    pthread_mutex_lock(cap->transport_lock);
    struct vsnd_stream *stream = &cap->rx.stream;
    int error = cap_stop(cap);
    if (!error)
        error = vsnd_stream_apply(stream, VSND_CONFIGURE, &cap->params);
    if (!error)
        error = vsnd_stream_apply(stream, VSND_PREPARE, NULL);
    pthread_mutex_unlock(cap->transport_lock);
    pthread_mutex_unlock(&cap->lock);
    return error;
}

static int32_t cap_trigger(HW_CONTEXT_T *hw, PCM_SUBCHN_CONTEXT_T *context,
                           enum pcm_trigger command)
{
    (void)hw;
    struct vsnd_capture *cap = (struct vsnd_capture *)context;
    pthread_mutex_lock(&cap->lock);
    pthread_mutex_lock(cap->transport_lock);
    int error;
    switch (command) {
    case ADO_PCM_TRIGGER_GO:
        error = cap_post(cap);
        if (!error)
            error = vsnd_stream_apply(&cap->rx.stream, VSND_START, NULL);
        if (!error) {
            cap->wait_timeouts = 0;
            cap->wake_pending = true;
            cap->active = true;
            pthread_cond_signal(&cap->wake);
        } else {
            (void)cap_stop(cap);
        }
        break;
    case ADO_PCM_TRIGGER_STOP_DRAIN:
    case ADO_PCM_TRIGGER_STOP_DROP:
        error = cap_stop(cap);
        break;
    default:
        error = EINVAL;
        break;
    }
    pthread_mutex_unlock(cap->transport_lock);
    pthread_mutex_unlock(&cap->lock);
    return error;
}

static uint32_t cap_position(HW_CONTEXT_T *hw, PCM_SUBCHN_CONTEXT_T *context,
                              const ado_pcm_hw_params_t *params, uint32_t *level)
{
    (void)hw;
    (void)params;
    struct vsnd_capture *cap = (struct vsnd_capture *)context;
    pthread_mutex_lock(&cap->lock);
    const uint32_t position = cap->rx.stream.position;
    pthread_mutex_unlock(&cap->lock);
    if (level)
        *level = 0;
    return position;
}

static ado_pcm_hw_t callbacks = {
    .acquire = cap_acquire, .release = cap_release, .prepare = cap_prepare,
    .trigger = cap_trigger, .position = cap_position,
};

int vsnd_capture_register(struct ado_card *card, struct vsnd_transport *transport,
                          uint32_t stream_id, const struct vsnd_pcm_info *offer,
                          struct vsnd_capture **out)
{
    if (!out)
        return EINVAL;
    *out = NULL;
    if (!card || !transport || !offer || offer->direction != VSND_INPUT ||
        !offer->channels_min || offer->channels_max < offer->channels_min)
        return EINVAL;
    if (!vsnd_card_transport_mutex || !vsnd_card_pcm_control)
        return ENOSYS;
    pthread_mutex_t *transport_lock = vsnd_card_transport_mutex(transport);
    if (!transport_lock)
        return EINVAL;

    ado_pcm_cap_t caps = {
        .chn_flags = SNDRV_PCM_INFO_BLOCK_TRANSFER | SNDRV_PCM_INFO_INTERLEAVED |
                     SNDRV_PCM_INFO_MMAP | SNDRV_PCM_INFO_MMAP_VALID,
        .min_voices = offer->channels_min,
        .max_voices = offer->channels_max > 2 ? 2 : offer->channels_max,
        .min_frags = 2, .min_fragsize = CAP_MIN_PERIOD, .max_fragsize = CAP_MAX_PERIOD,
        .max_dma_size = CAP_MAX_BUFFER,
    };
    const uint64_t formats = vsnd_get64(offer->formats);
    if (formats & (UINT64_C(1) << VSND_FMT_S16))
        caps.formats |= ADO_PCM_FMTBIT_S16_LE;
    if (formats & (UINT64_C(1) << VSND_FMT_S32))
        caps.formats |= ADO_PCM_FMTBIT_S32_LE;
    const uint64_t rates = vsnd_get64(offer->rates);
    for (size_t i = VSND_RATE_8000; i < sizeof capture_rates / sizeof capture_rates[0]; ++i) {
        if (rates & (UINT64_C(1) << i)) {
            const uint32_t flag = ado_pcm_rate2flag(capture_rates[i]);
            if (!flag)
                continue;
            caps.rates |= flag;
            if (!caps.min_rate)
                caps.min_rate = capture_rates[i];
            caps.max_rate = capture_rates[i];
        }
    }
    if (!caps.formats || !caps.rates || caps.min_voices > caps.max_voices)
        return ENOTSUP;

    struct vsnd_capture *cap = calloc(1, sizeof *cap);
    if (!cap)
        return ENOMEM;
    cap->card = card;
    cap->caps = caps;
    cap->transport_lock = transport_lock;
    cap->rx.transport = transport;
    vsnd_stream_init(&cap->rx.stream, stream_id, VSND_INPUT, &capture_ops, cap);
    int error = pthread_mutex_init(&cap->lock, NULL);
    if (error)
        goto free_cap;
    pthread_condattr_t wake_attrs;
    error = pthread_condattr_init(&wake_attrs);
    if (error)
        goto free_lock;
    error = pthread_condattr_setclock(&wake_attrs, CLOCK_MONOTONIC);
    if (!error)
        error = pthread_cond_init(&cap->wake, &wake_attrs);
    pthread_condattr_destroy(&wake_attrs);
    if (error)
        goto free_lock;
    paddr_t physical = 0;
    cap->records = ado_mmap_phys(card, sizeof *cap->records, PROT_READ | PROT_WRITE | PROT_NOCACHE,
                                 &physical);
    if (!cap->records || cap->records == MAP_FAILED) {
        error = errno ? errno : ENOMEM;
        goto free_wake;
    }
    cap->rx.header = &cap->records->header;
    cap->rx.status = &cap->records->status;
    cap->rx.header_pa = physical + offsetof(struct capture_records, header);
    cap->rx.status_pa = physical + offsetof(struct capture_records, status);

    ado_pcm_config_t config = {
        .subchns = 1, .capabilities = &cap->caps, .hw_funcs = &callbacks,
    };
    cap->pcm = ado_pcm_create(card, "Virtio Capture", 0, "virtio_capture", NULL, &config);
    if (!cap->pcm) {
        error = errno ? errno : EIO;
        goto free_records;
    }
    cap->registered_caps = ado_pcm_caps(cap->pcm, ADO_PCM_CHANNEL_CAPTURE);
    error = vsnd_thread_create(&cap->pump, VSND_THREAD_DATA, cap_pump, cap);
    if (error)
        goto free_pcm;
    pthread_mutex_lock(&capture_list_lock);
    cap->next = capture_list;
    capture_list = cap;
    pthread_mutex_unlock(&capture_list_lock);
    *out = cap;
    return 0;

free_pcm:
    ado_pcm_destroy(cap->pcm);
free_records:
    ado_munmap_phys(card, cap->records, sizeof *cap->records);
free_wake:
    pthread_cond_destroy(&cap->wake);
free_lock:
    pthread_mutex_destroy(&cap->lock);
free_cap:
    free(cap);
    return error;
}

void vsnd_capture_quiesce(struct vsnd_capture *cap)
{
    pthread_mutex_lock(&capture_list_lock);
    for (struct vsnd_capture **link = &capture_list; *link; link = &(*link)->next) {
        if (*link == cap) {
            *link = cap->next;
            break;
        }
    }
    pthread_mutex_unlock(&capture_list_lock);
    pthread_mutex_lock(&cap->lock);
    cap->closing = true;
    pthread_cond_signal(&cap->wake);
    pthread_mutex_unlock(&cap->lock);
    pthread_join(cap->pump, NULL);

    pthread_mutex_lock(cap->transport_lock);
    (void)cap_stop(cap);
    pthread_mutex_unlock(cap->transport_lock);
}

void vsnd_capture_destroy(struct vsnd_capture *cap, bool device_reset)
{
    /* The sound manager tears down the registered PCM and its subchannel.
     * Keep our mapped records pinned if the device may still use them. */
    if (device_reset || !cap->rx.ticket)
        ado_munmap_phys(cap->card, cap->records, sizeof *cap->records);
    pthread_cond_destroy(&cap->wake);
    pthread_mutex_destroy(&cap->lock);
    free(cap);
}
#endif
