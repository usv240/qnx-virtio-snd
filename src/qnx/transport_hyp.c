#include "transport.h"
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#ifndef VSND_TRANSPORT_HOST_TEST
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/neutrino.h>
#include <virtio_drvr.h>
#include <snd/audio_driver.h>
#include "vsnd_thread.h"
#endif

enum { QUEUE_COUNT = VSND_RXQ + 1 };

struct pending_buffer {
    void *cookie;
    bool active;
};

struct queue_state {
    vq_t *ring;
    struct pending_buffer *pending;
};

struct vsnd_transport {
    struct viod *device;
    unsigned instance;
    bool negotiated, ready, queue_fault;
    struct queue_state queues[QUEUE_COUNT];
    vsnd_irq_fn irq_fn;
    void *irq_ctx;
#ifndef VSND_TRANSPORT_HOST_TEST
    pthread_t irq_thread;
    atomic_bool irq_stopping;
    int irq_id, irq_channel, irq_connection;
#endif
};

static int io_permission(void)
{
    static _Thread_local bool enabled;
    if (!enabled) {
        if (ThreadCtl(_NTO_TCTL_IO_LEVEL, (void *)_NTO_IO_LEVEL_1) == -1)
            return errno;
        enabled = true;
    }
    return 0;
}

static int open_device(struct vsnd_transport *t)
{
    errno = 0;
    t->device = viod_find_pci(VIRTIO_DT_SOUND, t->instance, VFF_VERSION_100);
    return t->device ? 0 : (errno ? errno : ENODEV);
}

int vsnd_find(unsigned instance, struct vsnd_transport **out)
{
    if (!out)
        return EINVAL;
    *out = NULL;
    int error = io_permission();
    if (error)
        return error;
    struct vsnd_transport *t = calloc(1, sizeof *t);
    if (!t)
        return ENOMEM;
    t->instance = instance;
#ifndef VSND_TRANSPORT_HOST_TEST
    t->irq_id = -1;
    atomic_init(&t->irq_stopping, false);
#endif
    error = open_device(t);
    if (error) {
        free(t);
        return error;
    }
    *out = t;
    return 0;
}

static int result(int value)
{
    return value < 0 ? (errno ? errno : EIO) : value;
}

int vsnd_features(struct vsnd_transport *t, uint64_t wanted, uint64_t *accepted)
{
    if (!t || !accepted)
        return EINVAL;
    *accepted = 0;
    if (t->negotiated)
        return EBUSY;
    const uint64_t modern = UINT64_C(1) << VIRTIO_F_VERSION_1;
    if (!(wanted & modern))
        return ENOTSUP;
    int error = io_permission();
    if (error)
        return error;
    if (!t->device && (error = open_device(t)))
        return error;

    /* Use direct descriptors and split rings without event indices. */
    memset(t->device->feature, 0, sizeof t->device->feature);
    t->device->feature[1] = (uint32_t)(modern >> 32);
    error = result(viod_features(t->device));
    if (error)
        return error;
    if (!(t->device->feature[1] & (uint32_t)(modern >> 32)))
        return ENOTSUP;
    t->negotiated = true;
    *accepted = modern;
    return 0;
}

int vsnd_config(struct vsnd_transport *t, struct vsnd_counts *out)
{
    if (!t || !out)
        return EINVAL;
    if (!t->device)
        return ENODEV;
    int error = io_permission();
    if (error)
        return error;
    const struct device_read_section fields[] = {
        {offsetof(struct vsnd_config, jacks), 4},
        {offsetof(struct vsnd_config, streams), 4},
        {offsetof(struct vsnd_config, chmaps), 4}
    };
    struct vsnd_config config;
    error = result(viod_read_atomic_device_cfg(t->device, 3, fields, &config));
    if (error)
        return error;
    out->jacks = vsnd_get32(config.jacks);
    out->streams = vsnd_get32(config.streams);
    out->chmaps = vsnd_get32(config.chmaps);
    return 0;
}

static void close_device(struct vsnd_transport *t)
{
    if (t->device)
        viod_shutdown(t->device);
    t->device = NULL;
    for (unsigned i = 0; i < QUEUE_COUNT; ++i) {
        free(t->queues[i].pending);
        t->queues[i] = (struct queue_state){0};
    }
    t->negotiated = false;
    t->ready = false;
    t->queue_fault = false;
}

int vsnd_reset(struct vsnd_transport *t)
{
    if (!t)
        return EINVAL;
    if (!t->device)
        return 0;
    int error = io_permission();
    if (error)
        return error;
    vsnd_irq_detach(t);
    error = result(viod_reset(t->device));
    if (error)
        return error;
    /* The library owns the rings until shutdown. Discovery on the next
     * negotiation starts with a new device handle and no pending buffers. */
    close_device(t);
    return 0;
}

void vsnd_close(struct vsnd_transport *t)
{
    if (!t)
        return;
    vsnd_irq_detach(t);
    if (t->device)
        (void)io_permission();
    close_device(t);
    free(t);
}

static struct queue_state *get_queue(struct vsnd_transport *t, enum vsnd_queue queue)
{
    return t && (unsigned)queue < QUEUE_COUNT ? &t->queues[queue] : NULL;
}

int vsnd_make_queue(struct vsnd_transport *t, enum vsnd_queue queue,
                    uint16_t requested, uint16_t *actual)
{
    struct queue_state *state = get_queue(t, queue);
    if (!state || !requested || !actual)
        return EINVAL;
    *actual = 0;
    if (!t->negotiated || t->ready || state->ring)
        return EBUSY;
    int error = io_permission();
    if (error)
        return error;
    uint16_t limit = viod_queue_max_size(t->device, queue);
    if (!limit)
        return ENODEV;
    if (limit > requested)
        limit = requested;
    uint16_t capacity = 1;
    while (capacity <= limit / 2)
        capacity *= 2;

    struct pending_buffer *pending = calloc(capacity, sizeof *pending);
    if (!pending)
        return ENOMEM;
    errno = 0;
    vq_t *ring = viod_vq_create(t->device, queue, capacity);
    if (!ring) {
        error = errno ? errno : EIO;
        free(pending);
        return error;
    }
    *state = (struct queue_state){ .ring = ring, .pending = pending };
    *actual = (uint16_t)ring->num;
    return 0;
}

int vsnd_ready(struct vsnd_transport *t)
{
    if (!t)
        return EINVAL;
    if (t->ready)
        return 0;
    for (unsigned i = 0; i < QUEUE_COUNT; ++i)
        if (!t->queues[i].ring)
            return EBUSY;
    int error = io_permission();
    if (error)
        return error;
    error = result(viod_start(t->device));
    if (!error)
        t->ready = true;
    return error;
}

int vsnd_add(struct vsnd_transport *t, enum vsnd_queue queue,
             const struct vsnd_segment *segments, size_t count, void *cookie)
{
    struct queue_state *state = get_queue(t, queue);
    if (!state || !segments || !count)
        return EINVAL;
    vq_t *ring = state->ring;
    if (!ring)
        return ENXIO;
    if (t->queue_fault)
        return EIO;
    if (count > ring->num)
        return EAGAIN;

    unsigned writable = 0;
    for (size_t i = 0; i < count; ++i) {
        if (!segments[i].bytes ||
            segments[i].physical > UINT64_MAX - (segments[i].bytes - 1) ||
            (writable && !segments[i].device_writes))
            return EINVAL;
        writable += segments[i].device_writes;
    }
    unsigned desc;
    unsigned head = vq_alloc_chain(ring, &desc, (unsigned)count - writable, writable);
    if (head == VQ_INVALID_ID)
        return EAGAIN;
    for (size_t i = 0; i < count; ++i)
        desc = vq_desc_set(ring, desc, segments[i].physical, segments[i].bytes);
    state->pending[head] = (struct pending_buffer){ .cookie = cookie, .active = true };
    vq_put_to_device(ring, head, false);
    return 0;
}

int vsnd_notify(struct vsnd_transport *t, enum vsnd_queue queue)
{
    struct queue_state *state = get_queue(t, queue);
    if (!state)
        return EINVAL;
    if (!state->ring || !t->ready)
        return ENXIO;
    if (t->queue_fault)
        return EIO;
    int error = io_permission();
    if (error)
        return error;
    /* Publish the staged entries before the library kicks the device. */
    vq_notify(state->ring);
    return 0;
}

int vsnd_used(struct vsnd_transport *t, enum vsnd_queue queue, void **cookie,
              uint32_t *written)
{
    struct queue_state *state = get_queue(t, queue);
    if (!state || !cookie || !written)
        return EINVAL;
    vq_t *ring = state->ring;
    if (!ring)
        return ENXIO;
    if (t->queue_fault)
        return EIO;
    if (vq_empty(ring))
        return EAGAIN;

    uint32_t length;
    unsigned head = vq_get_from_device(ring, &length);
    if (head >= ring->num || !state->pending[head].active) {
        t->queue_fault = true;
        return EPROTO;
    }
    *cookie = state->pending[head].cookie;
    *written = length;
    state->pending[head] = (struct pending_buffer){0};
    vq_release_chain(ring, head);
    return 0;
}

bool vsnd_needs_reset(struct vsnd_transport *t)
{
    if (!t)
        return false;
    if (t->queue_fault)
        return true;
    return t->device && (io_permission() || viod_needs_reset(t->device));
}

static void deliver_interrupt(struct vsnd_transport *t, int irq_id)
{
    const struct viod_intr_info *intr = t->device->intrs;
    unsigned causes = viod_isr_status(t->device, intr);
    InterruptUnmask(0, irq_id);
    /* Reading clears the PCI status. Catch any edge raised while masked. */
    causes |= viod_isr_status(t->device, intr);
    causes &= VIRTIO_PCI_ISR_STATUS_QUEUE | VIRTIO_PCI_ISR_STATUS_CONFIG;
    if (causes)
        t->irq_fn(t->irq_ctx, causes);
}

#ifndef VSND_TRANSPORT_HOST_TEST
enum { IRQ_PULSE = _PULSE_CODE_MINAVAIL, IRQ_STOP };

struct irq_start {
    struct vsnd_transport *transport;
    sem_t ready;
    int error;
};

static void *irq_main(void *arg)
{
    struct irq_start *start = arg;
    struct vsnd_transport *t = start->transport;
    int error = io_permission();
    start->error = error;
    sem_post(&start->ready);
    if (error)
        return NULL;

    while (!atomic_load(&t->irq_stopping)) {
        struct _pulse pulse;
        if (MsgReceivePulse(t->irq_channel, &pulse, sizeof pulse, NULL) == -1) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (pulse.code == IRQ_STOP || atomic_load(&t->irq_stopping))
            break;
        if (pulse.code == IRQ_PULSE)
            deliver_interrupt(t, t->irq_id);
    }
    return NULL;
}

int vsnd_irq_attach(struct vsnd_transport *t, vsnd_irq_fn fn, void *ctx)
{
    if (!t || !fn || !t->device)
        return EINVAL;
    if (t->irq_id != -1)
        return EBUSY;
    const struct viod_intr_info *intr = t->device->intrs;
    if (!intr || intr->next)
        return ENOTSUP;

    struct irq_start start = { .transport = t };
    if (sem_init(&start.ready, 0, 0) == -1)
        return errno;
    int channel = ChannelCreate(_NTO_CHF_PRIVATE);
    int error = errno;
    if (channel == -1)
        goto end_start;
    int connection = ConnectAttach(0, 0, channel, _NTO_SIDE_CHANNEL, 0);
    error = errno;
    if (connection == -1)
        goto end_channel;
    struct sigevent event;
    /* Deliver the interrupt pulse at io-snd's interrupt priority, like the thread that receives it. */
    SIGEV_PULSE_INIT(&event, connection, vsnd_thread_priority(VSND_THREAD_IRQ), IRQ_PULSE, 0);
    int id = InterruptAttachEvent(intr->vector, &event, _NTO_INTR_FLAGS_NO_UNMASK);
    error = errno;
    if (id == -1)
        goto end_connection;

    atomic_store(&t->irq_stopping, false);
    t->irq_channel = channel;
    t->irq_connection = connection;
    t->irq_id = id;
    t->irq_fn = fn;
    t->irq_ctx = ctx;
    error = vsnd_thread_create(&t->irq_thread, VSND_THREAD_IRQ, irq_main, &start);
    if (error) {
        InterruptDetach(id);
        t->irq_id = -1;
        goto end_connection;
    }
    int waited;
    do {
        waited = sem_wait(&start.ready);
    } while (waited == -1 && errno == EINTR);
    error = waited == -1 ? errno : start.error;
    if (!error && InterruptUnmask(0, id) == -1 && errno != EAGAIN)
        error = errno;
    if (error)
        vsnd_irq_detach(t);
    sem_destroy(&start.ready);
    return error;

end_connection:
    ConnectDetach(connection);
end_channel:
    ChannelDestroy(channel);
end_start:
    sem_destroy(&start.ready);
    return error;
}

void vsnd_irq_ack(struct vsnd_transport *t, unsigned causes)
{
    causes &= VIRTIO_PCI_ISR_STATUS_QUEUE | VIRTIO_PCI_ISR_STATUS_CONFIG;
    if (t && t->irq_id != -1 && causes && !io_permission())
        viod_isr_ack(t->device, t->device->intrs, causes);
}

void vsnd_irq_detach(struct vsnd_transport *t)
{
    if (!t || t->irq_id == -1)
        return;
    atomic_store(&t->irq_stopping, true);
    bool woke = MsgSendPulse(t->irq_connection, -1, IRQ_STOP, 0) == 0;
    if (!woke)
        ChannelDestroy(t->irq_channel);
    pthread_join(t->irq_thread, NULL);
    InterruptDetach(t->irq_id);
    ConnectDetach(t->irq_connection);
    if (woke)
        ChannelDestroy(t->irq_channel);
    t->irq_id = -1;
    t->irq_fn = NULL;
    t->irq_ctx = NULL;
}
#endif
