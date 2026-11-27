/* clipd - shared clipboard daemon.
 *   clipd --node a --peer b [--data DIR] [--shared DIR] [--ctl PATH] [--max-string 1MiB]
 *         [--foreground] [--wal-limit 16MiB] [--chunk 256KiB] [--window 4]
 *         [--progress 8MiB] [--max-active 2] [--fsync group|per-record|none] [--throttle RATE] */
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/signalfd.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common.h"
#include "conn.h"
#include "ctl.h"
#include "loop.h"
#include "repl.h"
#include "snapshot.h"
#include "store.h"
#include "uring.h"
#include "wal.h"
#include "xfer.h"

static uint64_t parse_size(const char *s) {
    char *end;
    double v = strtod(s, &end);
    while (*end == ' ') end++;
    uint64_t m = 1;
    switch (*end) {
    case 'k': case 'K': m = 1ull << 10; break;
    case 'm': case 'M': m = 1ull << 20; break;
    case 'g': case 'G': m = 1ull << 30; break;
    }
    return (uint64_t)(v * (double)m);
}

static void usage(void) {
    fprintf(stderr, "usage: clipd --node a --peer b [--data DIR] [--shared DIR] [--ctl PATH] [--max-string SIZE]\n"
                    "             [--foreground] [--wal-limit SIZE] [--chunk SIZE] [--window N] [--progress SIZE]\n"
                    "             [--max-active N] [--fsync group|per-record|none] [--throttle RATE]\n");
    exit(64);
}

static handler_t sig_h;
static int sig_fd;
static void on_signal(handler_t *h, uint32_t ev) {
    (void)h;
    (void)ev;
    struct signalfd_siginfo si;
    if (read(sig_fd, &si, sizeof si) == sizeof si) {
        logmsg("signal %u received, shutting down", si.ssi_signo);
        loop_stop();
    }
}

static int check_node_id(void) {
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/node.id", cfg.data_dir);
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
        char c = 0;
        ssize_t n = read(fd, &c, 1);
        close(fd);
        if (n == 1 && c != cfg.node) {
            fprintf(stderr, "clipd: %s says this data dir belongs to node '%c', not '%c'\n", path, c, cfg.node);
            return -1;
        }
        return 0;
    }
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0) return -1;
    char buf[2] = {cfg.node, '\n'};
    int ok = write(fd, buf, 2) == 2 && fsync(fd) == 0;
    close(fd);
    fsync_dir_of(path);
    return ok ? 0 : -1;
}

int main(int argc, char **argv) {
    cfg.max_string = 1u << 20;
    cfg.chunk_size = 256 * 1024;
    cfg.window = 4;
    cfg.progress_every = 8u << 20;
    cfg.wal_limit = 16u << 20;
    cfg.max_active = 2;
    cfg.fsync_mode = FSYNC_GROUP;
    cfg.link_enabled = 1;
    snprintf(cfg.data_dir, sizeof cfg.data_dir, "/data");
    snprintf(cfg.shared_dir, sizeof cfg.shared_dir, "/shared");
    snprintf(cfg.ctl_path, sizeof cfg.ctl_path, "%s", getenv("CLIP_CTL") ? getenv("CLIP_CTL") : "/run/clip/ctl.sock");

    static struct option opts[] = {
        {"node", 1, 0, 'n'},      {"peer", 1, 0, 'p'},       {"data", 1, 0, 'd'},     {"shared", 1, 0, 's'},
        {"ctl", 1, 0, 'c'},       {"max-string", 1, 0, 'm'}, {"foreground", 0, 0, 'f'}, {"wal-limit", 1, 0, 'w'},
        {"chunk", 1, 0, 'k'},     {"window", 1, 0, 'W'},     {"progress", 1, 0, 'P'}, {"max-active", 1, 0, 'a'},
        {"fsync", 1, 0, 'F'},     {"throttle", 1, 0, 't'},   {"help", 0, 0, 'h'},     {0, 0, 0, 0}};
    int o;
    while ((o = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        switch (o) {
        case 'n': cfg.node = optarg[0]; break;
        case 'p': cfg.peer = optarg[0]; break;
        case 'd': snprintf(cfg.data_dir, sizeof cfg.data_dir, "%s", optarg); break;
        case 's': snprintf(cfg.shared_dir, sizeof cfg.shared_dir, "%s", optarg); break;
        case 'c': snprintf(cfg.ctl_path, sizeof cfg.ctl_path, "%s", optarg); break;
        case 'm': cfg.max_string = parse_size(optarg); break;
        case 'f': cfg.foreground = 1; break;
        case 'w': cfg.wal_limit = parse_size(optarg); break;
        case 'k': cfg.chunk_size = parse_size(optarg); break;
        case 'W': cfg.window = atoi(optarg); break;
        case 'P': cfg.progress_every = parse_size(optarg); break;
        case 'a': cfg.max_active = atoi(optarg); break;
        case 'F':
            cfg.fsync_mode = !strcmp(optarg, "none") ? FSYNC_NONE : !strcmp(optarg, "per-record") ? FSYNC_PER_RECORD : FSYNC_GROUP;
            break;
        case 't': cfg.throttle_bps = parse_size(optarg); break;
        default: usage();
        }
    }
    if (!cfg.node || !cfg.peer || cfg.node == cfg.peer || cfg.node < 'a' || cfg.node > 'z' || cfg.peer < 'a' ||
        cfg.peer > 'z')
        usage();
    if (cfg.window < 1 || cfg.window > MAX_WINDOW || cfg.chunk_size < 4096 || cfg.chunk_size > (64u << 20)) usage();
    if (cfg.max_active < 1) cfg.max_active = 1;

    mkdir(cfg.data_dir, 0755);
    mkdir(cfg.shared_dir, 0755);
    if (check_node_id() < 0) return 1;

    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/lock", cfg.data_dir);
    int lock_fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (lock_fd < 0 || flock(lock_fd, LOCK_EX | LOCK_NB) < 0) {
        fprintf(stderr, "clipd: another daemon is using %s\n", cfg.data_dir);
        return 1;
    }

    /* daemonize: the parent exits once the child signals that it is listening */
    int ready_pipe[2] = {-1, -1};
    snprintf(path, sizeof path, "%s/clipd.log", cfg.data_dir);
    if (!cfg.foreground) {
        if (pipe(ready_pipe) < 0) return 1;
        pid_t pid = fork();
        if (pid < 0) return 1;
        if (pid > 0) {
            close(ready_pipe[1]);
            char msg[256] = {0};
            ssize_t n = read(ready_pipe[0], msg, sizeof msg - 1);
            if (n > 0 && !strncmp(msg, "OK", 2)) {
                printf("clipd %c listening on %s (log: %s/clipd.log)\n", cfg.node, cfg.ctl_path, cfg.data_dir);
                return 0;
            }
            fprintf(stderr, "clipd failed to start; see %s\n", path);
            return 1;
        }
        close(ready_pipe[0]);
        setsid();
        int nul = open("/dev/null", O_RDWR);
        int lfd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
        dup2(nul, 0);
        dup2(lfd, 1);
        dup2(lfd, 2);
        close(nul);
        close(lfd);
    } else {
        log_open_file(path);
    }

    signal(SIGPIPE, SIG_IGN);
    sigset_t ss;
    sigemptyset(&ss);
    sigaddset(&ss, SIGTERM);
    sigaddset(&ss, SIGINT);
    sigprocmask(SIG_BLOCK, &ss, NULL);

    if (loop_init() < 0) return 1;
    uio_init(64);

    logmsg("starting node %c (peer %c), data %s, io_uring %s", cfg.node, cfg.peer, cfg.data_dir,
           uio_enabled() ? "on" : "off");
    int64_t t0 = mono_ns();
    uint64_t snap_lsn = 0;
    if (snapshot_load(&snap_lsn) < 0) {
        logmsg("FATAL: snapshot.bin is corrupt; refusing to start");
        return 1;
    }
    snprintf(path, sizeof path, "%s/wal.log", cfg.data_dir);
    if (wal_open_and_recover(path, snap_lsn) < 0) {
        logmsg("FATAL: cannot open/recover %s: %s", path, strerror(errno));
        return 1;
    }
    rstats.ms = (mono_ns() - t0) / 1e6;
    logmsg("recovered in %.2f ms: %llu WAL record(s) replayed, %zu live item(s), next id %c%llu", rstats.ms,
           (unsigned long long)rstats.records, store_count(1), cfg.node, (unsigned long long)st.next_item_seq);

    if (ctl_init() < 0 || repl_init() < 0) return 1;
    sig_fd = signalfd(-1, &ss, SFD_NONBLOCK | SFD_CLOEXEC);
    sig_h.cb = on_signal;
    loop_add(sig_fd, EPOLLIN, &sig_h);

    if (ready_pipe[1] >= 0) {
        if (write(ready_pipe[1], "OK\n", 3) < 0) { /* parent gone; keep running */ }
        close(ready_pipe[1]);
    }
    logmsg("listening on %s and %s/%c.sock", cfg.ctl_path, cfg.shared_dir, cfg.node);

    xfer_resume_all();
    loop_run();
    unlink(cfg.ctl_path);
    logmsg("stopped");
    return 0;
}
