#pragma once

#include <kj/async-unix.h>
#include <kj/debug.h>
#include <csignal>
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#ifdef __linux__
#include <sys/signalfd.h>
#endif

namespace coworkerd {

// SIGTERM and SIGINT reach the event loop through a descriptor. Linux uses
// signalfd. macOS uses a self-pipe: its kqueue signal notification can precede
// visibility in sigpending(), leaving KJ's blocked signal unconsumed after the
// EV_CLEAR hint. A handler's pipe write occurs only after actual delivery.
class ShutdownSignals {
public:
  // Construct before starting worker threads, and keep this receiver alive
  // until they have stopped. Linux leaves the signals blocked for signalfd;
  // macOS unblocks them after installing the handler and its pipe. Both retain
  // a notification that arrives before next(), even if the parent ignored it.
  ShutdownSignals() {
#ifdef __linux__
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGTERM);
    sigaddset(&mask, SIGINT);
    KJ_SYSCALL(pthread_sigmask(SIG_BLOCK, &mask, nullptr));
    struct sigaction action = {};
    action.sa_handler = [](int) {};
    sigemptyset(&action.sa_mask);
    KJ_SYSCALL(sigaction(SIGTERM, &action, nullptr));
    KJ_SYSCALL(sigaction(SIGINT, &action, nullptr));
    KJ_SYSCALL(descriptor = signalfd(-1, &mask, SFD_NONBLOCK | SFD_CLOEXEC));
#elif __APPLE__
    KJ_REQUIRE(signalWriter == -1, "only one shutdown signal receiver may be active");
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask, SIGTERM);
    sigaddset(&mask, SIGINT);
    KJ_SYSCALL(pthread_sigmask(SIG_BLOCK, &mask, &originalMask));
    bool ready = false;
    KJ_DEFER(if (!ready) {
      signalWriter = -1;
      if (descriptor >= 0) close(descriptor);
      if (writer >= 0) close(writer);
      if (termInstalled) sigaction(SIGTERM, &oldTerm, nullptr);
      if (intInstalled) sigaction(SIGINT, &oldInt, nullptr);
      pthread_sigmask(SIG_SETMASK, &originalMask, nullptr);
    });
    int descriptors[2];
    KJ_SYSCALL(pipe(descriptors));
    descriptor = descriptors[0]; writer = descriptors[1];
    for (int fd: descriptors) {
      KJ_SYSCALL(fcntl(fd, F_SETFD, FD_CLOEXEC));
      KJ_SYSCALL(fcntl(fd, F_SETFL, O_NONBLOCK));
    }
    struct sigaction action = {};
    action.sa_handler = &receive;
    action.sa_mask = mask;
    KJ_SYSCALL(sigaction(SIGTERM, &action, &oldTerm)); termInstalled = true;
    KJ_SYSCALL(sigaction(SIGINT, &action, &oldInt)); intInstalled = true;
    signalWriter = writer;
    // Threads created later may receive either signal too; each handler only
    // writes one byte atomically, without touching the event loop or allocating.
    KJ_SYSCALL(pthread_sigmask(SIG_UNBLOCK, &mask, nullptr));
    ready = true;
#else
    kj::UnixEventPort::captureSignal(SIGTERM);
    kj::UnixEventPort::captureSignal(SIGINT);
#endif
  }
  ~ShutdownSignals() noexcept(false) {
#if __APPLE__
    sigset_t mask;
    sigemptyset(&mask); sigaddset(&mask, SIGTERM); sigaddset(&mask, SIGINT);
    KJ_SYSCALL(pthread_sigmask(SIG_BLOCK, &mask, nullptr));
    signalWriter = -1;
    if (writer >= 0) close(writer);
    KJ_SYSCALL(sigaction(SIGTERM, &oldTerm, nullptr));
    KJ_SYSCALL(sigaction(SIGINT, &oldInt, nullptr));
#endif
    if (descriptor >= 0) close(descriptor);
#if __APPLE__
    KJ_SYSCALL(pthread_sigmask(SIG_SETMASK, &originalMask, nullptr));
#endif
  }
  KJ_DISALLOW_COPY_AND_MOVE(ShutdownSignals);
  // The next signal's number. One wait at a time; the wait (its observer in the event port) lasts no longer than
  // the promise, so the port can go before this object does.
  kj::Promise<int> next(kj::UnixEventPort& port) {
#if defined(__linux__) || defined(__APPLE__)
    kj::UnixEventPort::FdObserver observer(port, descriptor, kj::UnixEventPort::FdObserver::OBSERVE_READ);
    for (;;) {
#ifdef __linux__
      signalfd_siginfo info;
      const auto n = read(descriptor, &info, sizeof(info));
      if (n == sizeof(info)) co_return int(info.ssi_signo);
#else
      unsigned char info;
      const auto n = read(descriptor, &info, sizeof(info));
      if (n == sizeof(info)) co_return int(info);
#endif
      KJ_REQUIRE(n < 0 && (errno == EAGAIN || errno == EINTR), "cannot read the shutdown signals", n, errno);
      if (errno == EAGAIN) co_await observer.whenBecomesReadable();
    }
#else
    auto info = co_await port.onSignal(SIGTERM).exclusiveJoin(port.onSignal(SIGINT));
    co_return info.si_signo;
#endif
  }

private:
  int descriptor = -1;
#if __APPLE__
  int writer = -1;
  sigset_t originalMask;
  struct sigaction oldTerm = {}, oldInt = {};
  bool termInstalled = false, intInstalled = false;
  static inline volatile sig_atomic_t signalWriter = -1;
  static void receive(int signum) noexcept {
    const int savedErrno = errno;
    const unsigned char value = static_cast<unsigned char>(signum);
    const int fd = signalWriter;
    if (fd >= 0) {
      ssize_t written;
      do { written = write(fd, &value, sizeof(value)); } while (written < 0 && errno == EINTR);
      // EAGAIN means shutdown notifications already fill the pipe. They remain
      // readable; a signal storm must never block the interrupted thread.
    }
    errno = savedErrno;
  }
#endif
};


}  // namespace coworkerd
