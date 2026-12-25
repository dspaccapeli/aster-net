/* TCP sockets and the network poller (D12, option B part 2). Compiled once per program, like
   task.c, since the poller exists once.

   Sockets are non-blocking, and each is registered once, edge-triggered, with kqueue or epoll for both reading and
   writing, as Go does. Each fd has a descriptor that holds, for reading and for writing, how many events it has had and
   a list of the tasks waiting for the next. A call that would block puts its parker on the list and parks; the poller
   thread counts the event and unparks them all. So a wait costs no system call beyond the one that would have blocked.
   A plain thread waits in poll() instead.

   Functions return a value >= 0, or a negative error code: -errno, or -(NET_GAI_BASE + a getaddrinfo error). */

#include "runtime.h"

#if !defined(ASTER_RUNTIME_ABI) || ASTER_RUNTIME_ABI != 2
#error "@aster/net requires ASTER_RUNTIME_ABI == 2 (Aster v0.0.9)"
#endif

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <sys/socket.h>

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
#define NET_KQUEUE 1
#include <sys/event.h>
#elif defined(__linux__)
#define NET_EPOLL 1
#include <sys/epoll.h>
#endif

enum { NET_GAI_BASE = 200000 };

/* --- Descriptors: one per fd, in a two-level table that is never freed --- */

typedef struct {
    _Atomic uint32_t events; /* changed holding mu */
    AsterParker* waiting;    /* guarded by mu */
} NetDir;

typedef struct {
    pthread_mutex_t mu;
    NetDir rd, wr;
    atomic_bool polled; /* registered with the poller; if not, waits use poll() */
} NetDesc;

enum { DESC_CHUNK = 1024, DESC_CHUNKS = 1024 }; /* fds up to about a million; beyond, waits use poll() */

static _Atomic(NetDesc*) desc_table[DESC_CHUNKS];
static pthread_mutex_t desc_mu = PTHREAD_MUTEX_INITIALIZER;

/* A late event for a closed fd lands on the descriptor its number now names. That can only cost a spurious retry:
   every wait tries its call again before waiting. */
static NetDesc* desc_of(int fd) {
    if (fd < 0 || fd >= DESC_CHUNK * DESC_CHUNKS) {
        return NULL;
    }
    _Atomic(NetDesc*)* slot = &desc_table[fd / DESC_CHUNK];
    NetDesc* chunk = atomic_load(slot);
    if (!chunk) {
        pthread_mutex_lock(&desc_mu);
        chunk = atomic_load(slot);
        if (!chunk) {
            chunk = (NetDesc*)calloc(DESC_CHUNK, sizeof(NetDesc));
            if (!chunk) {
                aster_panic("out of memory", __FILE__, __LINE__);
            }
            for (int i = 0; i < DESC_CHUNK; i++) {
                pthread_mutex_init(&chunk[i].mu, NULL);
            }
            atomic_store(slot, chunk);
        }
        pthread_mutex_unlock(&desc_mu);
    }
    return &chunk[fd % DESC_CHUNK];
}

/* --- The poller --- */

static int poller_fd = -1;
static pthread_once_t poller_once = PTHREAD_ONCE_INIT;

/* Something happened in one direction: count it and wake every waiter. One edge may stand for several connections, so
   waking a single task could leave the rest asleep; those that find nothing wait again. */
static void ready(NetDesc* d, NetDir* dir) {
    pthread_mutex_lock(&d->mu);
    atomic_fetch_add(&dir->events, 1);
    AsterParker* p = dir->waiting;
    dir->waiting = NULL;
    while (p) {
        AsterParker* next = p->next; /* p may be gone once it is unparked and mu is free */
        p->listed = false;
        aster_unpark(p);
        p = next;
    }
    pthread_mutex_unlock(&d->mu);
}

static void* poller_main(void* arg) {
    (void)arg;
    for (;;) {
#if NET_KQUEUE
        struct kevent evs[128];
        int n = kevent(poller_fd, NULL, 0, evs, 128, NULL);
        for (int i = 0; i < n; i++) {
            NetDesc* d = (NetDesc*)evs[i].udata;
            if (evs[i].filter == EVFILT_READ || (evs[i].flags & (EV_EOF | EV_ERROR))) {
                ready(d, &d->rd);
            }
            if (evs[i].filter == EVFILT_WRITE || (evs[i].flags & (EV_EOF | EV_ERROR))) {
                ready(d, &d->wr);
            }
        }
#elif NET_EPOLL
        struct epoll_event evs[128];
        int n = epoll_wait(poller_fd, evs, 128, -1);
        for (int i = 0; i < n; i++) {
            NetDesc* d = (NetDesc*)evs[i].data.ptr;
            uint32_t e = evs[i].events;
            if (e & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                ready(d, &d->rd);
            }
            if (e & (EPOLLOUT | EPOLLHUP | EPOLLERR)) {
                ready(d, &d->wr);
            }
        }
#else
        int n = 0;
#endif
        if (n < 0 && errno != EINTR) {
            aster_panic("the network poller failed", __FILE__, __LINE__);
        }
    }
    return NULL;
}

static void start_poller(void) {
#if NET_KQUEUE
    poller_fd = kqueue();
    if (poller_fd >= 0) {
        fcntl(poller_fd, F_SETFD, FD_CLOEXEC);
    }
#elif NET_EPOLL
    poller_fd = epoll_create1(EPOLL_CLOEXEC);
#endif
    if (poller_fd < 0) {
        return; /* waits then use poll(), and a task holds its worker */
    }
    pthread_t tid;
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if (pthread_create(&tid, &attr, poller_main, NULL) != 0) {
        aster_panic("could not start the network poller", __FILE__, __LINE__);
    }
    pthread_attr_destroy(&attr);
}

/* Registers a new socket for both directions, for good. */
static void poller_register(int fd) {
    NetDesc* d = desc_of(fd);
    if (!d) {
        return;
    }
    pthread_once(&poller_once, start_poller);
    bool ok = false;
#if NET_KQUEUE
    if (poller_fd >= 0) {
        struct kevent evs[2];
        EV_SET(&evs[0], fd, EVFILT_READ, EV_ADD | EV_CLEAR, 0, 0, d);
        EV_SET(&evs[1], fd, EVFILT_WRITE, EV_ADD | EV_CLEAR, 0, 0, d);
        ok = kevent(poller_fd, evs, 2, NULL, 0, NULL) == 0;
    }
#elif NET_EPOLL
    if (poller_fd >= 0) {
        struct epoll_event ev;
        memset(&ev, 0, sizeof ev);
        ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
        ev.data.ptr = d;
        ok = epoll_ctl(poller_fd, EPOLL_CTL_ADD, fd, &ev) == 0;
    }
#endif
    atomic_store(&d->polled, ok);
}

static void poller_unregister(int fd) {
    NetDesc* d = desc_of(fd);
    if (d) {
        atomic_store(&d->polled, false);
        /* Wake any task still parked on this fd so closing a socket cannot strand it forever. */
        ready(d, &d->rd);
        ready(d, &d->wr);
    }
#if NET_EPOLL
    if (poller_fd >= 0) {
        struct epoll_event ev; /* ignored, but kernels before 2.6.9 want one */
        memset(&ev, 0, sizeof ev);
        epoll_ctl(poller_fd, EPOLL_CTL_DEL, fd, &ev);
    }
#endif
    /* kqueue drops the registrations when the fd is closed. */
}

static int64_t deadline_from_ms(int64_t timeout_ms) {
    if (timeout_ms < 0) {
        return -1;
    }
    int64_t now = aster_now_ms();
    if (timeout_ms > INT64_MAX - now) {
        return INT64_MAX;
    }
    return now + timeout_ms;
}

/* How many events fd has had in one direction. Read it before a call that may block, and give it to wait_fd. */
static uint32_t events_seen(int fd, bool for_write) {
    NetDesc* d = desc_of(fd);
    return d ? atomic_load(for_write ? &d->wr.events : &d->rd.events) : 0;
}

/* Waits until fd may be ready to read (or write), or until deadline (aster_now_ms; -1 for none).
   Returns false if the deadline expired. A task parks until the poller wakes it, unless there has been an event since
   seen: any number of tasks may wait on one fd. A thread waits in poll(). */
static bool wait_fd(int fd, bool for_write, uint32_t seen, int64_t deadline) {
    if (deadline >= 0 && aster_now_ms() >= deadline) {
        return false;
    }
    NetDesc* d = aster_in_task() ? desc_of(fd) : NULL;
    if (d && atomic_load(&d->polled)) {
        NetDir* dir = for_write ? &d->wr : &d->rd;
        pthread_mutex_lock(&d->mu);
        /* poller_unregister clears polled before its last events, so this cannot strand a task on a closed fd. */
        if (atomic_load(&dir->events) != seen || !atomic_load(&d->polled)) {
            pthread_mutex_unlock(&d->mu);
            return true;
        }
        AsterParker p;
        aster_parker_init(&p);
        p.next = dir->waiting;
        p.listed = true;
        dir->waiting = &p;
        aster_park(&p, &d->mu, deadline);
        pthread_mutex_lock(&d->mu);
        bool expired = p.listed; /* else an event took it off the list */
        if (expired) {
            AsterParker** at = &dir->waiting;
            while (*at != &p) {
                at = &(*at)->next;
            }
            *at = p.next;
        }
        pthread_mutex_unlock(&d->mu);
        aster_parker_destroy(&p);
        return !expired;
    }
    struct pollfd pf;
    pf.fd = fd;
    pf.events = for_write ? POLLOUT : POLLIN;
    pf.revents = 0;
    for (;;) {
        int ms = -1;
        if (deadline >= 0) {
            int64_t left = deadline - aster_now_ms();
            if (left <= 0) {
                return false;
            }
            ms = left > (int64_t)INT32_MAX ? (int)INT32_MAX : (int)left;
        }
        int r = poll(&pf, 1, ms);
        if (r > 0) {
            return true;
        }
        if (r == 0) {
            return false;
        }
        if (errno != EINTR) {
            return true;
        }
    }
}

/* --- Sockets --- */

static void prepare_socket(int fd) {
    int flags = fcntl(fd, F_GETFL);
    if (flags >= 0) {
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
    fcntl(fd, F_SETFD, FD_CLOEXEC);
    int one = 1;
#ifdef SO_NOSIGPIPE
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one); /* a closed peer is an error, not a signal */
#endif
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
}

static void prepare(int fd) {
    prepare_socket(fd);
    poller_register(fd);
}

static int resolve(AsterStr host, uint16_t port, bool passive, struct addrinfo** res) {
    struct addrinfo hints;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = passive ? AI_PASSIVE : 0;
    char service[8];
    snprintf(service, sizeof service, "%u", (unsigned)port);
    char host_stack[256];
    char* host_heap = NULL;
    const char* node = NULL;
    size_t host_len = aster_str_len(&host);
    if (host_len > 0) {
        const char* text = aster_str_ptr(&host);
        if (memchr(text, '\0', host_len) != NULL) {
            return -EINVAL;
        }
        char* buf = host_stack;
        if (host_len >= sizeof host_stack) {
            host_heap = (char*)aster_alloc(host_len + 1);
            buf = host_heap;
        }
        memcpy(buf, text, host_len);
        buf[host_len] = '\0';
        node = buf;
    }
    int rc = getaddrinfo(node, service, &hints, res);
    int saved_errno = errno;
    free(host_heap);
    if (rc == 0) {
        return 0;
    }
    if (rc == EAI_SYSTEM && saved_errno != 0) {
        return -saved_errno;
    }
    return -(NET_GAI_BASE + rc);
}

int32_t aster_net_listen(AsterStr host, uint16_t port) {
    struct addrinfo* res;
    int rc = resolve(host, port, true, &res);
    if (rc < 0) {
        return rc;
    }
    int err = EADDRNOTAVAIL;
    for (struct addrinfo* ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) {
            err = errno;
            continue;
        }
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        if (bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && listen(fd, 1024) == 0) {
            prepare(fd);
            freeaddrinfo(res);
            return fd;
        }
        err = errno;
        close(fd);
    }
    freeaddrinfo(res);
    return -err;
}

int32_t aster_net_accept_timeout(int32_t lfd, int64_t timeout_ms) {
    int64_t deadline = deadline_from_ms(timeout_ms);
    for (;;) {
        uint32_t seen = events_seen(lfd, false);
        int fd = accept(lfd, NULL, NULL);
        if (fd >= 0) {
            prepare(fd);
            return fd;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (!wait_fd(lfd, false, seen, deadline)) {
                return -ETIMEDOUT;
            }
        } else if (errno != EINTR && errno != ECONNABORTED) {
            return -errno;
        }
    }
}

int32_t aster_net_accept(int32_t lfd) {
    return aster_net_accept_timeout(lfd, -1);
}

int32_t aster_net_connect_timeout(AsterStr host, uint16_t port, int64_t timeout_ms) {
    int64_t deadline = deadline_from_ms(timeout_ms);
    struct addrinfo* res;
    int rc = resolve(host, port, false, &res);
    if (rc < 0) {
        return rc;
    }
    int err = EADDRNOTAVAIL;
    for (struct addrinfo* ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) {
            err = errno;
            continue;
        }
        prepare_socket(fd);
        bool registered = false;
        int r = connect(fd, ai->ai_addr, ai->ai_addrlen);
        if (r == 0) {
            poller_register(fd);
            freeaddrinfo(res);
            return fd;
        }
        if (errno == EINPROGRESS) {
            /* Register after connect() moves the socket out of unconnected state, so EVFILT_WRITE/EPOLLOUT only fires
               when the handshake finishes or fails. Loop if a stale event wakes wait_fd before connect completes. */
            uint32_t seen = events_seen(fd, true);
            poller_register(fd);
            registered = true;
            for (;;) {
                if (!wait_fd(fd, true, seen, deadline)) {
                    err = ETIMEDOUT;
                    r = -1;
                    break;
                }
                seen = events_seen(fd, true);
                socklen_t len = sizeof err;
                err = 0;
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) != 0) {
                    err = errno;
                    r = -1;
                    break;
                }
                if (err != 0) {
                    r = -1;
                    break;
                }
                r = connect(fd, ai->ai_addr, ai->ai_addrlen);
                if (r == 0 || errno == EISCONN) {
                    r = 0;
                    break;
                }
                if (errno == EALREADY || errno == EINPROGRESS || errno == EINTR) {
                    continue;
                }
                err = errno;
                r = -1;
                break;
            }
        } else {
            err = errno;
        }
        if (r == 0) {
            freeaddrinfo(res);
            return fd;
        }
        if (registered) {
            poller_unregister(fd);
        }
        close(fd);
        if (err == ETIMEDOUT) {
            break;
        }
    }
    freeaddrinfo(res);
    return -err;
}

int32_t aster_net_connect(AsterStr host, uint16_t port) {
    return aster_net_connect_timeout(host, port, -1);
}

/* Up to n bytes; 0 once the peer has closed. */
int64_t aster_net_read_timeout(int32_t fd, void* buf, size_t n, int64_t timeout_ms) {
    int64_t deadline = deadline_from_ms(timeout_ms);
    for (;;) {
        uint32_t seen = events_seen(fd, false);
        ssize_t r = read(fd, buf, n);
        if (r >= 0) {
            return (int64_t)r;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (!wait_fd(fd, false, seen, deadline)) {
                return -ETIMEDOUT;
            }
        } else if (errno != EINTR) {
            return -errno;
        }
    }
}

int64_t aster_net_read(int32_t fd, void* buf, size_t n) {
    return aster_net_read_timeout(fd, buf, n, -1);
}

/* All of s, waiting for room as often as needed. */
int64_t aster_net_write_timeout(int32_t fd, AsterStr s, int64_t timeout_ms) {
    int64_t deadline = deadline_from_ms(timeout_ms);
    const char* bytes = aster_str_ptr(&s);
    size_t len = aster_str_len(&s);
    size_t done = 0;
    while (done < len) {
        uint32_t seen = events_seen(fd, true);
#ifdef MSG_NOSIGNAL
        ssize_t r = send(fd, bytes + done, len - done, MSG_NOSIGNAL);
#else
        ssize_t r = send(fd, bytes + done, len - done, 0);
#endif
        if (r > 0) {
            done += (size_t)r;
        } else if (r == 0) {
            return -EPIPE;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (!wait_fd(fd, true, seen, deadline)) {
                return -ETIMEDOUT;
            }
        } else if (errno != EINTR) {
            return -errno;
        }
    }
    return (int64_t)done;
}

int64_t aster_net_write(int32_t fd, AsterStr s) {
    return aster_net_write_timeout(fd, s, -1);
}

int32_t aster_net_shutdown(int32_t fd, int32_t how) {
    int c_how = SHUT_RDWR;
    if (how == 0) {
        c_how = SHUT_RD;
    } else if (how == 1) {
        c_how = SHUT_WR;
    }
    if (shutdown(fd, c_how) != 0) {
        return -errno;
    }
    return 0;
}

bool aster_net_is_timeout(int32_t code) {
    return code == ETIMEDOUT;
}

void aster_net_close(int32_t fd) {
    poller_unregister(fd);
    close(fd);
}

int32_t aster_net_local_port(int32_t fd) {
    struct sockaddr_storage ss;
    socklen_t len = sizeof ss;
    if (getsockname(fd, (struct sockaddr*)&ss, &len) != 0) {
        return -errno;
    }
    if (ss.ss_family == AF_INET6) {
        return ntohs(((struct sockaddr_in6*)&ss)->sin6_port);
    }
    return ntohs(((struct sockaddr_in*)&ss)->sin_port);
}

/* The text for an error code from the functions above. */
AsterStr aster_net_error_text(int32_t code) {
    if (code >= NET_GAI_BASE - 1000) {
        const char* m = gai_strerror(code - NET_GAI_BASE);
        return aster_str_from_bytes((const uint8_t*)m, strlen(m));
    }
    return aster_errno_text(code);
}

/* New text holding the n bytes read into buf. */
AsterStr aster_net_bytes(void* buf, size_t n) {
    return aster_str_from_bytes((const uint8_t*)buf, n);
}

int64_t aster_net_read_ptr(int32_t fd, uint8_t* buf, size_t n) {
    return aster_net_read(fd, (void*)buf, n);
}
