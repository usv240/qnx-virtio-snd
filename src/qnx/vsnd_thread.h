#ifndef VSND_THREAD_H
#define VSND_THREAD_H

#include <errno.h>
#include <pthread.h>

/* The driver's threads run at the priorities io-snd is configured with (intr_thread_prio for the interrupt
 * thread, data_thread_prio for the stream threads; io-snd defaults 50 and 25, settable in [global]), not at
 * the priority of whichever io-snd thread creates them (10 by default). With inherited priority 10, any load
 * above priority 10 stopped playback and capture, however high the application's own audio thread ran. */
enum vsnd_thread_role { VSND_THREAD_DATA, VSND_THREAD_IRQ };

#if defined(__QNXNTO__) && defined(ADO_MAJOR_VERSION)
static inline int vsnd_thread_priority(enum vsnd_thread_role role)
{
    return role == VSND_THREAD_IRQ ? (int)global_options.intr_thread_prio : (int)global_options.data_thread_prio;
}
#endif

static inline int vsnd_thread_create(pthread_t *thread, enum vsnd_thread_role role, void *(*start)(void *),
                                     void *arg)
{
#if defined(__QNXNTO__) && defined(ADO_MAJOR_VERSION)
    int priority = vsnd_thread_priority(role);
    if (priority > 0) {
        int error = ado_thread_create(thread, priority, PTHREAD_CREATE_JOINABLE, start, arg);
        if (error == -1)
            return errno ? errno : EAGAIN;
        return error;
    }
#else
    (void)role;
#endif
    return pthread_create(thread, NULL, start, arg);
}

#endif
