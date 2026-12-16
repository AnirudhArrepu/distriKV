#pragma once

#include "common.hpp"
#include <string>
#include <map>
#include <vector>
#include <optional>

// A single (key, value) pair from an sstable. A nullopt value is a tombstone.
struct KVEntry {
    std::string key;
    std::optional<std::string> value;
};

struct SSTable {
    std::string fileName;
    std::vector<KVEntry> entries;
};

// ---------------------------------------------------------------------------
// LSM: in-memory memtable + immutable sstables persisted on disk.
// Lookup order: memtable -> sstables (newest first).
// ---------------------------------------------------------------------------
class LSM {
public:
    using MemTable = std::map<std::string, std::optional<std::string>>;

    static constexpr size_t kFlushThreshold = 100;

    LSM() = default;
    explicit LSM(const std::string& dataDir);

    void apply(const Cmd& cmd);
    std::optional<std::string> get(const std::string& key) const;

    // Write the memtable to a new sstable file and clear it.
    void flush();
    // Compact all sstables + memtable into a single sstable.
    void compact();
    // Flush automatically if the memtable grew past the threshold.
    void maybeFlush();
    size_t memtableSize() const { return memtable_.size(); }

    // Load all sst-*.bin files from the given directory.
    void load(const std::string& dir);

private:
    MemTable memtable_;
    std::vector<SSTable> sstables_; // oldest -> newest
    std::string dataDir_;
    int nextSstId_ = 0;

    void writeSstableFile(const std::string& fileName, const std::vector<KVEntry>& entries) const;
    void readSstableFile(const std::string& path, std::vector<KVEntry>& entries) const;
};
