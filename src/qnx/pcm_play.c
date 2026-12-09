#include "vsnd_stream.h"
#include <errno.h>
#include <stdbool.h>
#include <stdatomic.h>

/* Keep one ring slot available while the device owns two periods. */
enum { PLAY_DEPTH = 2, PLAY_MIN_PERIODS = PLAY_DEPTH + 1 };
enum {
    PLAY_TAIL_NS = 40000000, PLAY_RECLAIM_NS = 100000000,
    PLAY_POLL_NS = 1000000, NS_PER_SECOND = 1000000000
};

/* The versioned shared memory layout is also used by tools/vsnd-info.c. */
struct play_counters {
    _Atomic uint64_t sequence;
    _Atomic uint64_t submitted, ok, errors, dma, prepares, bytes;
    _Atomic uint64_t rate, period_bytes, period_frames, buffer_frames;
};

static void play_count_submit(struct play_counters *counters, uint32_t bytes)
{
    if (counters) {
        ++counters->sequence;
        ++counters->submitted;
        counters->bytes += bytes;
        ++counters->sequence;
    }
}

static void play_count_prepare(struct play_counters *counters,
                               const struct vsnd_params *params, unsigned rate)
{
    if (counters) {
        const unsigned frame_bytes = (params->format == VSND_FMT_S16 ? 2 : 4) *
                                     params->channels;
        ++counters->sequence;
        ++counters->prepares;
        counters->rate = rate;
        counters->period_bytes = params->period_bytes;
        counters->period_frames = params->period_bytes / frame_bytes;
        counters->buffer_frames = params->buffer_bytes / frame_bytes;
        ++counters->sequence;
    }
}

static void play_count_dma(struct play_counters *counters)
{
    if (counters)
        ++counters->dma;
}

static int play_params(const struct vsnd_pcm_info *offer, unsigned format,
                       unsigned rate, unsigned channels, uint32_t period,
                       uint32_t periods, struct vsnd_params *out)
{
    if ((format != VSND_FMT_S16 && format != VSND_FMT_S32) ||
        rate < VSND_RATE_8000 || rate > VSND_RATE_192000 ||
        channels < 1 || channels > 2 ||
        channels < offer->channels_min || channels > offer->channels_max ||
        !(vsnd_get64(offer->formats) & (UINT64_C(1) << format)) ||
        !(vsnd_get64(offer->rates) & (UINT64_C(1) << rate)))
        return EINVAL;

    const unsigned frame = (format == VSND_FMT_S16 ? 2 : 4) * channels;
    if (!period || period % frame || periods < PLAY_MIN_PERIODS ||
        periods > UINT32_MAX / period)
        return EINVAL;

    *out = (struct vsnd_params){
        .buffer_bytes = period * periods, .period_bytes = period,
        .channels = channels, .format = format, .rate = rate
    };
    return 0;
}

static int play_fill(struct vsnd_stream *stream, int ready)
{
    /* Ready periods include buffers already owned by the device. */
    while ((stream->state == VSND_PREPARED || stream->state == VSND_RUNNING) &&
           stream->inflight < PLAY_DEPTH && (int)stream->inflight < ready) {
        int error = vsnd_stream_submit(stream);
        if (error)
            return error;
    }
    return 0;
}

static enum vsnd_status play_count_return(struct play_counters *counters,
                                          const struct vsnd_pcm_status *reply,
                                          uint32_t written)
{
    /* latency_bytes is informational (virtio 1.2, 5.14.6.8). QEMU 8.2 sends 0 for a played
     * period; QEMU 11.1 sends a nonzero value for played periods, so a
     * nonzero latency cannot mean "not played". Judge the transfer by its status. */
    uint32_t latency;
    const bool complete = written == sizeof *reply &&
                          !vsnd_parse_xfer(reply, written, &latency);
    if (counters) {
        _Atomic uint64_t *count = complete ? &counters->ok : &counters->errors;
        ++*count;
    }
    return complete ? VSND_S_OK : VSND_S_IO_ERR;
}

static void play_service(void *context, bool (*retire)(void *), void (*refill)(void *))
{
    /* Refill after each return, including when the producer writes between polls. */
    do {
        refill(context);
    } while (retire(context));
}

static int play_request_stop(struct vsnd_stream *stream, uint64_t *deadline,
                             bool drained, uint64_t now)
{
    if (drained && !stream->inflight && now) {
        if (!*deadline)
            *deadline = now + PLAY_TAIL_NS;
        if (now < *deadline)
            return 0;
    }
    *deadline = 0;
    return vsnd_stream_apply(stream, VSND_STOP, NULL);
}

#ifdef __QNXNTO__
#include "transport.h"
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <snd/audio_driver.h>
#include "vsnd_thread.h"

int vsnd_card_request(HW_CONTEXT_T *hw, const void *request, uint32_t size,
                      void *reply, uint32_t capacity, uint32_t *written);
struct pcm_subchn_context *vsnd_card_playback(HW_CONTEXT_T *hw);

struct play_message {
    struct vsnd_pcm_xfer transfer;
    struct vsnd_pcm_status status;
};

struct play_period {
    uint64_t ticket;
    bool pending;
};

struct pcm_subchn_context {
    HW_CONTEXT_T *hw;
    struct vsnd_transport *transport;
    pthread_mutex_t *lock;
    pthread_cond_t wake;
    pthread_t worker;
    bool closing;
    ado_pcm_t *pcm;
    ado_pcm_cap_t cap;
    ado_pcm_config_t config;
    const ado_pcm_chmap_t *chmaps[3];
    ado_pcm_subchn_t *subchn;
    struct vsnd_pcm_info offer;
    struct vsnd_stream stream;
    struct vsnd_params params;
    uint64_t sample_physical;
    struct play_message *messages;
    uint64_t message_physical;
    struct play_period periods[PLAY_DEPTH];
    uint64_t stop_deadline;
    uint64_t next_prepare_log;
    time_t next_completion_log;
    struct play_counters *counters;
    char counters_name[48];
};

static void open_counters(struct pcm_subchn_context *play)
{
    const mode_t mode = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;
    const size_t bytes = sizeof *play->counters;
    snprintf(play->counters_name, sizeof play->counters_name,
             "/vsnd-playback-v1-%u", (unsigned)ado_pcm_get_devno(play->pcm));
    /* A previous instance may have been stopped without running destroy. */
    shm_unlink(play->counters_name);
    int fd = shm_open(play->counters_name, O_CREAT | O_EXCL | O_RDWR, mode);
    if (fd == -1)
        return;
    if (fchmod(fd, mode) == 0 && ftruncate(fd, bytes) == 0) {
        void *map = mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (map != MAP_FAILED)
            play->counters = map;
    }
    close(fd);
    if (!play->counters)
        shm_unlink(play->counters_name);
}

static int send_control(void *context, uint32_t id, enum vsnd_request code,
                        const struct vsnd_params *params)
{
    struct pcm_subchn_context *play = context;
    union {
        struct vsnd_pcm_set_params params;
        struct vsnd_pcm_hdr control;
    } request;
    uint32_t size;
    int error;

    if (code == VSND_PCM_SET_PARAMS) {
        size = sizeof request.params;
        error = vsnd_build_params(&request.params, id, params);
    } else {
        size = sizeof request.control;
        error = vsnd_build_control(&request.control, code, id);
    }
    struct vsnd_hdr reply;
    uint32_t written;
    if (!error)
        error = vsnd_card_request(play->hw, &request, size, &reply, sizeof reply, &written);
    if (!error)
        error = vsnd_parse_status(&reply, written);
    return error;
}

static int submit_period(void *context, uint32_t id, uint32_t offset,
                         uint32_t bytes, uint64_t ticket)
{
    struct pcm_subchn_context *play = context;
    for (unsigned i = 0; i < PLAY_DEPTH; ++i) {
        struct play_period *period = &play->periods[i];
        if (period->pending)
            continue;
        struct play_message *message = &play->messages[i];
        const uint64_t physical = play->message_physical + i * sizeof *message;
        int error = vsnd_build_xfer(&message->transfer, id);
        if (error)
            return error;
        message->status = (struct vsnd_pcm_status){0};
        const struct vsnd_segment segments[] = {
            { physical + offsetof(struct play_message, transfer), sizeof message->transfer, false },
            { play->sample_physical + offset, bytes, false },
            { physical + offsetof(struct play_message, status), sizeof message->status, true }
        };
        error = vsnd_add(play->transport, VSND_TXQ, segments, 3, period);
        if (!error) {
            *period = (struct play_period){ .ticket = ticket, .pending = true };
            play_count_submit(play->counters, bytes);
        }
        return error;
    }
    return EAGAIN;
}

static const struct vsnd_stream_ops stream_ops = {
    .control = send_control, .submit = submit_period
};

static int fill_tx(struct pcm_subchn_context *play)
{
    const uint32_t before = play->stream.inflight;
    int error = play_fill(&play->stream, ado_pcm_get_frags_used_n(play->subchn));
    if (play->stream.inflight != before) {
        int notified = vsnd_notify(play->transport, VSND_TXQ);
        if (!error)
            error = notified;
    }
    return error;
}

static int take_period(struct pcm_subchn_context *play, unsigned *index, enum vsnd_status *status)
{
    void *cookie;
    uint32_t written;
    int error = vsnd_used(play->transport, VSND_TXQ, &cookie, &written);
    if (error)
        return error;
    for (unsigned i = 0; i < PLAY_DEPTH; ++i) {
        if (cookie == &play->periods[i] && play->periods[i].pending) {
            play->periods[i].pending = false;
            *index = i;
            *status = play_count_return(play->counters, &play->messages[i].status, written);
            return 0;
        }
    }
    return EPROTO;
}

static uint64_t play_now(void)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return 0;
    return (uint64_t)now.tv_sec * NS_PER_SECOND + now.tv_nsec;
}

static unsigned pending_periods(const struct pcm_subchn_context *play)
{
    unsigned pending = 0;
    for (unsigned i = 0; i < PLAY_DEPTH; ++i)
        pending += play->periods[i].pending;
    return pending;
}

/* Keep the old buffer until every return is visible on the data queue.
 * The control reply and the data returns are read from separate queues. */
static int reclaim_tx(struct pcm_subchn_context *play)
{
    const struct timespec pause = { .tv_nsec = PLAY_POLL_NS };
    uint64_t deadline = 0;
    for (;;) {
        unsigned index;
        enum vsnd_status status;
        const int error = take_period(play, &index, &status);
        if (!error)
            continue;
        if (error != EAGAIN)
            return error;
        if (!pending_periods(play))
            return 0;

        const uint64_t now = play_now();
        if (!now)
            return EIO;
        if (!deadline)
            deadline = now + PLAY_RECLAIM_NS;
        if (now >= deadline)
            return ETIMEDOUT;
        if (nanosleep(&pause, NULL) != 0 && errno != EINTR)
            return errno;
    }
}

static int finish_play_tail(struct pcm_subchn_context *play)
{
    while (play->stop_deadline && !play->closing) {
        const uint64_t due = play->stop_deadline;
        const struct timespec until = {
            .tv_sec = due / NS_PER_SECOND, .tv_nsec = due % NS_PER_SECOND
        };
        const int waited = pthread_cond_clockwait(&play->wake, play->lock,
                                                  CLOCK_MONOTONIC, &until);
        if (!waited || play->stop_deadline != due)
            continue;
        const int error = play_request_stop(&play->stream, &play->stop_deadline, false, 0);
        pthread_cond_broadcast(&play->wake);
        return error;
    }
    return 0;
}

/* STOP can be followed by a new prepare on the same sound manager handle. */
static int unprepare(struct pcm_subchn_context *play, const char **step)
{
    struct vsnd_stream *stream = &play->stream;
    /* Keep the output active until the tail has had time to reach it. */
    *step = "drain/STOP";
    int error = finish_play_tail(play);
    if (!error && stream->state == VSND_RUNNING) {
        *step = "STOP";
        error = play_request_stop(stream, &play->stop_deadline, false, 0);
    }
    if (!error && (stream->state == VSND_STOPPED || stream->state == VSND_PREPARED)) {
        *step = "RELEASE";
        error = vsnd_stream_apply(stream, VSND_RELEASE, NULL);
    }
    if (error)
        return error;

    /* A prior RELEASE may have succeeded while some returns were still pending. */
    *step = "reclaim";
    return reclaim_tx(play);
}

static void log_prepare_error(struct pcm_subchn_context *play, const char *step, int error)
{
    static const char *const states[] = {
        [VSND_IDLE] = "idle", [VSND_CONFIGURED] = "configured",
        [VSND_PREPARED] = "prepared", [VSND_RUNNING] = "running", [VSND_STOPPED] = "stopped"
    };
    const uint64_t now = play_now();
    if (now < play->next_prepare_log)
        return;
    play->next_prepare_log = now + UINT64_C(5) * NS_PER_SECOND;
    ado_error_fmt("vsnd: playback prepare step=%s error=%d state=%s stream=%u inflight=%u pending=%u guard=%u",
                  step, error, states[play->stream.state], play->stream.id, play->stream.inflight,
                  pending_periods(play), (unsigned)(play->stop_deadline != 0));
}

static const struct {
    int hz;
    uint32_t mask;
} rates[] = {
    [VSND_RATE_8000] = { 8000, ADO_PCM_RATE_8000 },
    [VSND_RATE_11025] = { 11025, ADO_PCM_RATE_11025 },
    [VSND_RATE_16000] = { 16000, ADO_PCM_RATE_16000 },
    [VSND_RATE_22050] = { 22050, ADO_PCM_RATE_22050 },
    [VSND_RATE_32000] = { 32000, ADO_PCM_RATE_32000 },
    [VSND_RATE_44100] = { 44100, ADO_PCM_RATE_44100 },
    [VSND_RATE_48000] = { 48000, ADO_PCM_RATE_48000 },
    [VSND_RATE_64000] = { 64000, ADO_PCM_RATE_64000 },
    [VSND_RATE_88200] = { 88200, ADO_PCM_RATE_88200 },
    [VSND_RATE_96000] = { 96000, ADO_PCM_RATE_96000 },
    [VSND_RATE_176400] = { 176400, ADO_PCM_RATE_176400 },
    [VSND_RATE_192000] = { 192000, ADO_PCM_RATE_192000 }
};

static int32_t acquire(HW_CONTEXT_T *hw, struct pcm_subchn_context **context,
                       ado_pcm_hw_params_t *params, ado_pcm_subchn_t *subchn, uint32_t *why)
{
    struct pcm_subchn_context *play = vsnd_card_playback(hw);
    *context = NULL;
    unsigned format;
    switch (params->format.format) {
    case SND_PCM_FORMAT_S16_LE: format = VSND_FMT_S16; break;
    case SND_PCM_FORMAT_S32_LE: format = VSND_FMT_S32; break;
    default:
        *why = ADO_PCM_PARAMS_BAD_FORMAT;
        return EINVAL;
    }
    unsigned rate = VSND_RATE_8000;
    while (rate <= VSND_RATE_192000 && rates[rate].hz != params->format.rate)
        ++rate;
    if (rate > VSND_RATE_192000 || !(play->cap.rates & rates[rate].mask)) {
        *why = ADO_PCM_PARAMS_BAD_RATE;
        return EINVAL;
    }
    if (params->format.voices < (int32_t)play->cap.min_voices ||
        params->format.voices > (int32_t)play->cap.max_voices) {
        *why = ADO_PCM_PARAMS_BAD_VOICES;
        return EINVAL;
    }
    struct vsnd_params geometry;
    int error = play_params(&play->offer, format, rate, params->format.voices,
                            params->frag_size, params->nfrags, &geometry);
    if (error || geometry.buffer_bytes > play->cap.max_dma_size) {
        *why = ADO_PCM_PARAMS_BAD_FORMAT;
        return EINVAL;
    }

    pthread_mutex_lock(play->lock);
    *why = ADO_PCM_PARAMS_NO_CHANNEL;
    error = play->subchn ? EBUSY : ado_subchn_buf_alloc(subchn, params, ADO_BUF_DMA_SAFE);
    if (!error && (params->pcmbuf.size < geometry.buffer_bytes ||
                   (uint64_t)params->pcmbuf.phys_addr > UINT64_MAX - (geometry.buffer_bytes - 1))) {
        ado_subchn_buf_free(subchn);
        error = EINVAL;
    }
    if (!error) {
        play->subchn = subchn;
        play->sample_physical = params->pcmbuf.phys_addr;
        play->params = geometry;
        *context = play;
    }
    pthread_mutex_unlock(play->lock);
    return error;
}

static int32_t release(HW_CONTEXT_T *hw, struct pcm_subchn_context *play)
{
    (void)hw;
    pthread_mutex_lock(play->lock);
    const char *step;
    int error = unprepare(play, &step);
    if (!error && play->subchn) {
        /* A failed PREPARE leaves an offer with no outstanding transfers. */
        if (play->stream.state == VSND_CONFIGURED)
            vsnd_stream_apply(&play->stream, VSND_RESET, NULL);
        ado_subchn_buf_free(play->subchn);
        play->subchn = NULL;
    }
    pthread_mutex_unlock(play->lock);
    return error;
}

static int32_t prepare(HW_CONTEXT_T *hw, struct pcm_subchn_context *play)
{
    (void)hw;
    pthread_mutex_lock(play->lock);
    const char *step;
    int error = unprepare(play, &step);
    if (!error && play->stream.state == VSND_IDLE) {
        step = "SET_PARAMS";
        error = vsnd_stream_apply(&play->stream, VSND_CONFIGURE, &play->params);
    }
    if (!error) {
        step = "PREPARE";
        error = vsnd_stream_apply(&play->stream, VSND_PREPARE, NULL);
    }
    if (error)
        log_prepare_error(play, step, error);
    else
        play_count_prepare(play->counters, &play->params, rates[play->params.rate].hz);
    pthread_mutex_unlock(play->lock);
    return error;
}

static int32_t trigger(HW_CONTEXT_T *hw, struct pcm_subchn_context *play,
                       enum pcm_trigger command)
{
    (void)hw;
    pthread_mutex_lock(play->lock);
    int error = 0;
    if (command == ADO_PCM_TRIGGER_GO) {
        if (play->stream.state == VSND_PREPARED) {
            error = fill_tx(play);
            if (!error)
                error = vsnd_stream_apply(&play->stream, VSND_START, NULL);
        } else {
            error = EINVAL;
        }
    } else if (play->stream.state == VSND_RUNNING) {
        const bool drained = command == ADO_PCM_TRIGGER_STOP_DRAIN &&
                             ado_pcm_get_frags_used_n(play->subchn) == 0;
        error = play_request_stop(&play->stream, &play->stop_deadline,
                                  drained, drained ? play_now() : 0);
    }
    pthread_cond_broadcast(&play->wake);
    pthread_mutex_unlock(play->lock);
    return error;
}

static uint32_t position(HW_CONTEXT_T *hw, struct pcm_subchn_context *play,
                         const ado_pcm_hw_params_t *params, uint32_t *level)
{
    (void)hw;
    (void)params;
    if (level)
        *level = 0;
    pthread_mutex_lock(play->lock);
    uint32_t offset = play->stream.position;
    pthread_mutex_unlock(play->lock);
    return offset;
}

static ado_pcm_hw_t callbacks = {
    .acquire = acquire, .release = release, .prepare = prepare,
    .trigger = trigger, .position = position
};

static bool retire_tx(void *context)
{
    struct pcm_subchn_context *play = context;
    unsigned index;
    enum vsnd_status status;
    if (play->closing || play->stream.state != VSND_RUNNING ||
        take_period(play, &index, &status) != 0)
        return false;

    int error = vsnd_stream_complete(&play->stream, play->periods[index].ticket, status);
    if (error) {
        struct timespec now;
        if (clock_gettime(CLOCK_MONOTONIC, &now) == 0 &&
            now.tv_sec >= play->next_completion_log) {
            play->next_completion_log = now.tv_sec + 5;
            ado_error_fmt("vsnd: playback completion error %d", error);
        }
    }
    /* EIO still retires the period and frees its space in the playback ring. */
    if (error == 0 || error == EIO) {
        ado_pcm_subchn_t *subchn = play->subchn;
        play_count_dma(play->counters);
        pthread_mutex_unlock(play->lock);
        dma_interrupt(subchn);
        pthread_mutex_lock(play->lock);
    }
    return true;
}

static void refill_tx(void *context)
{
    struct pcm_subchn_context *play = context;
    if (!play->closing && !play->stop_deadline && play->stream.state == VSND_RUNNING) {
        int error = fill_tx(play);
        if (error)
            ado_error_fmt("vsnd: playback queue error %d", error);
    }
}

static void service_tx(struct pcm_subchn_context *play)
{
    if (ado_pcm_trylock(play->pcm, ADO_PCM_CHANNEL_PLAYBACK) != EOK)
        return;
    /* The sound manager can call position or stop from dma_interrupt.
     * Keep the channel locked and drop our lock around that call. */
    pthread_mutex_lock(play->lock);
    play_service(play, retire_tx, refill_tx);
    pthread_mutex_unlock(play->lock);
    ado_pcm_unlock(play->pcm, ADO_PCM_CHANNEL_PLAYBACK);
}

static void *play_worker(void *context)
{
    struct pcm_subchn_context *play = context;
    pthread_mutex_lock(play->lock);
    while (!play->closing) {
        if (play->stop_deadline) {
            const int error = finish_play_tail(play);
            if (error)
                ado_error_fmt("vsnd: playback stop error %d", error);
            continue;
        }
        if (play->stream.state != VSND_RUNNING) {
            pthread_cond_wait(&play->wake, play->lock);
            continue;
        }
        /* A shared interrupt can miss a wake. Recheck for returned periods
         * while running. Only a returned buffer can advance playback. */
        struct timespec deadline;
        clock_gettime(CLOCK_MONOTONIC, &deadline);
        deadline.tv_nsec += PLAY_POLL_NS;
        if (deadline.tv_nsec >= NS_PER_SECOND) {
            deadline.tv_nsec -= NS_PER_SECOND;
            ++deadline.tv_sec;
        }
        pthread_cond_clockwait(&play->wake, play->lock, CLOCK_MONOTONIC, &deadline);
        pthread_mutex_unlock(play->lock);
        service_tx(play);
        pthread_mutex_lock(play->lock);
    }
    pthread_mutex_unlock(play->lock);
    return NULL;
}

void vsnd_play_wake(struct pcm_subchn_context *play)
{
    pthread_mutex_lock(play->lock);
    pthread_cond_signal(&play->wake);
    pthread_mutex_unlock(play->lock);
}

void vsnd_play_quiesce(struct pcm_subchn_context *play)
{
    if (play) {
        pthread_mutex_lock(play->lock);
        play->closing = true;
        pthread_cond_broadcast(&play->wake);
        pthread_mutex_unlock(play->lock);
        pthread_join(play->worker, NULL);
    }
}

void vsnd_play_destroy(struct pcm_subchn_context *play)
{
    if (play) {
        if (play->counters) {
            shm_unlink(play->counters_name);
            munmap(play->counters, sizeof *play->counters);
        }
        if (play->messages != MAP_FAILED)
            munmap(play->messages, sizeof(struct play_message) * PLAY_DEPTH);
        pthread_cond_destroy(&play->wake);
        free(play);
    }
}

ado_pcm_t *vsnd_play_pcm(struct pcm_subchn_context *play)
{
    return play->pcm;
}

int vsnd_play_register(HW_CONTEXT_T *hw, ado_card_t *card, struct vsnd_transport *transport,
                       pthread_mutex_t *lock, uint32_t id, const struct vsnd_pcm_info *offer,
                       struct pcm_subchn_context **out)
{
    ado_pcm_cap_t cap = {
        .chn_flags = SNDRV_PCM_INFO_BLOCK_TRANSFER | SNDRV_PCM_INFO_INTERLEAVED |
                     SNDRV_PCM_INFO_MMAP | SNDRV_PCM_INFO_MMAP_VALID,
        .min_voices = offer->channels_min, .max_voices = offer->channels_max > 2 ? 2 : offer->channels_max,
        .min_fragsize = 64, .max_fragsize = 65536, .min_frags = PLAY_MIN_PERIODS,
        .max_dma_size = 262144
    };
    const uint64_t formats = vsnd_get64(offer->formats);
    if (formats & (UINT64_C(1) << VSND_FMT_S16))
        cap.formats |= ADO_PCM_FMTBIT_S16_LE;
    if (formats & (UINT64_C(1) << VSND_FMT_S32))
        cap.formats |= ADO_PCM_FMTBIT_S32_LE;
    for (unsigned i = VSND_RATE_8000; i <= VSND_RATE_192000; ++i) {
        if (vsnd_get64(offer->rates) & (UINT64_C(1) << i)) {
            cap.rates |= rates[i].mask;
            if (!cap.min_rate)
                cap.min_rate = rates[i].hz;
            cap.max_rate = rates[i].hz;
        }
    }
    if (!cap.formats || !cap.rates || cap.min_voices > cap.max_voices)
        return ENOTSUP;

    struct pcm_subchn_context *play = calloc(1, sizeof *play);
    if (!play)
        return ENOMEM;
    int error = pthread_cond_init(&play->wake, NULL);
    if (error) {
        free(play);
        return error;
    }
    const size_t bytes = sizeof(struct play_message) * PLAY_DEPTH;
    play->messages = mmap(NULL, bytes, PROT_READ | PROT_WRITE | PROT_NOCACHE,
                          MAP_SHARED | MAP_ANON | MAP_PHYS, NOFD, 0);
    error = errno;
    if (play->messages == MAP_FAILED)
        goto fail;
    off64_t physical;
    size_t contiguous;
    if (mem_offset64(play->messages, NOFD, bytes, &physical, &contiguous) == -1) {
        error = errno;
        goto fail;
    }
    if (contiguous < bytes) {
        error = EIO;
        goto fail;
    }
    play->hw = hw;
    play->transport = transport;
    play->lock = lock;
    play->message_physical = physical;
    play->offer = *offer;
    play->cap = cap;
    for (uint32_t voices = cap.min_voices; voices <= cap.max_voices; ++voices)
        play->chmaps[voices - cap.min_voices] = ado_pcm_get_default_chmap(voices);
    play->config = (ado_pcm_config_t){
        .subchns = 1, .capabilities = &play->cap,
        .hw_funcs = &callbacks, .chmap_list = play->chmaps,
    };
    vsnd_stream_init(&play->stream, id, VSND_OUTPUT, &stream_ops, play);
    *out = play;
    play->pcm = ado_pcm_create(card, "Virtio playback", 0, "virtio", &play->config, NULL);
    if (play->pcm) {
        open_counters(play);
        error = vsnd_thread_create(&play->worker, VSND_THREAD_DATA, play_worker, play);
        if (!error)
            return 0;
        ado_pcm_destroy(play->pcm);
    } else {
        error = errno ? errno : EIO;
    }
    *out = NULL;
fail:
    vsnd_play_destroy(play);
    return error;
}
#endif
