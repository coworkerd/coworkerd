#pragma once

#include <kj/exception.h>

#include <iostream>
#include <mutex>
#include <string>
#include <vector>

namespace coworkerd {

// What a thread beside the control loop has to say. The control loop writes it: the one sink of the process belongs to
// that loop, and so does the cache that removes secrets from a diagnostic.
class LoopLines {
public:
  // More than this does not wait. What was dropped is counted in a line of its own.
  static constexpr size_t LIMIT_BYTES = 1 << 20;

  // On any thread.
  void line(std::string text) { add({.text = std::move(text)}); }
  void diagnostic(kj::LogSeverity severity, const char* file, int line, int depth, kj::StringPtr text) {
    add({.text = text.cStr(), .severity = severity, .file = file, .line = line, .depth = depth});
  }

  // On the control loop.
  void write() {
    std::vector<Entry> taken;
    size_t lost;
    {
      std::lock_guard lock(mutex);
      std::swap(taken, waiting);
      bytes = 0;
      lost = std::exchange(dropped, 0);
    }
    for (auto& entry : taken) {
      if (entry.file == nullptr) std::cout << entry.text << std::endl;
      else kj::getExceptionCallback().logMessage(entry.severity, entry.file, entry.line, entry.depth, kj::heapString(entry.text.data(), entry.text.size()));
    }
    if (lost) std::cout << "[do-log] {\"event\":\"lines-dropped\",\"lines\":" << lost << "}" << std::endl;
  }

private:
  struct Entry {
    std::string text;
    kj::LogSeverity severity = kj::LogSeverity::INFO;  // of a diagnostic, like what follows
    const char* file = nullptr;
    int line = 0, depth = 0;
  };
  void add(Entry entry) {
    std::lock_guard lock(mutex);
    if (bytes + entry.text.size() > LIMIT_BYTES) { ++dropped; return; }
    bytes += entry.text.size();
    waiting.push_back(std::move(entry));
  }

  std::mutex mutex;
  std::vector<Entry> waiting;
  size_t bytes = 0, dropped = 0;
};

}  // namespace coworkerd
