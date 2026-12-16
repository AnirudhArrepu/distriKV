#include "lsm.hpp"
#include <algorithm>
#include <cstdio>
#include <fstream>
#include <filesystem>

LSM::LSM(const std::string& dataDir) : dataDir_(dataDir) {
    load(dataDir_);
}

void LSM::load(const std::string& dir) {
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec)) return;
    std::vector<std::string> files;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        if (!entry.is_regular_file()) continue;
        std::string n = entry.path().filename().string();
        if (n.rfind("sst-", 0) == 0 && n.size() > 4 && n.substr(n.size() - 4) == ".bin") {
            files.push_back(n);
        }
    }
    std::sort(files.begin(), files.end());
    for (const auto& n : files) {
        std::vector<KVEntry> entries;
        readSstableFile(dir + "/" + n, entries);
        if (!entries.empty()) sstables_.push_back({n, entries});
    }
}

void LSM::apply(const Cmd& cmd) {
    if (cmd.kind == CmdKind::Put) {
        memtable_[cmd.key] = cmd.value;
    } else if (cmd.kind == CmdKind::Del) {
        memtable_[cmd.key] = std::nullopt; // tombstone
    }
}

std::optional<std::string> LSM::get(const std::string& key) const {
    auto it = memtable_.find(key);
    if (it != memtable_.end()) {
        if (it->second.has_value()) return *it->second;
        return std::nullopt; // tombstone
    }
    for (auto rit = sstables_.rbegin(); rit != sstables_.rend(); ++rit) {
        for (const auto& e : rit->entries) {
            if (e.key == key) {
                if (e.value.has_value()) return *e.value;
                return std::nullopt; // tombstone shadows older value
            }
        }
    }
    return std::nullopt;
}

void LSM::flush() {
    if (memtable_.empty()) return;
    std::vector<KVEntry> entries;
    for (const auto& kv : memtable_) {
        KVEntry e;
        e.key = kv.first;
        e.value = kv.second;
        entries.push_back(e);
    }
    std::string name = "sst-" + std::to_string(nextSstId_++) + ".bin";
    writeSstableFile(name, entries);
    sstables_.push_back({name, entries});
    memtable_.clear();
}

void LSM::maybeFlush() {
    if (memtable_.size() >= kFlushThreshold) flush();
}

void LSM::compact() {
    std::map<std::string, std::optional<std::string>> merged;
    for (const auto& s : sstables_) {
        for (const auto& e : s.entries) merged[e.key] = e.value;
    }
    for (const auto& kv : memtable_) merged[kv.first] = kv.second;
    std::vector<KVEntry> entries;
    for (const auto& kv : merged) {
        KVEntry e;
        e.key = kv.first;
        e.value = kv.second;
        entries.push_back(e);
    }
    if (entries.empty()) return;
    std::string name = "sst-" + std::to_string(nextSstId_++) + ".bin";
    writeSstableFile(name, entries);
    for (const auto& s : sstables_) {
        std::remove((dataDir_ + "/" + s.fileName).c_str());
    }
    sstables_.clear();
    sstables_.push_back({name, entries});
    memtable_.clear();
}

void LSM::writeSstableFile(const std::string& fileName, const std::vector<KVEntry>& entries) const {
    std::ofstream f(dataDir_ + "/" + fileName, std::ios::binary);
    for (const auto& e : entries) {
        f << e.key << '\x1f';
        if (e.value.has_value()) {
            f << "v\x1f" << *e.value;
        } else {
            f << "d";
        }
        f << "\n";
    }
}

void LSM::readSstableFile(const std::string& path, std::vector<KVEntry>& entries) const {
    std::ifstream f(path);
    std::string line;
    while (std::getline(f, line)) {
        if (line.empty()) continue;
        size_t p1 = line.find('\x1f');
        if (p1 == std::string::npos) continue;
        KVEntry e;
        e.key = line.substr(0, p1);
        std::string rest = line.substr(p1 + 1);
        if (rest == "d") {
            // tombstone: key\x1fd
            entries.push_back(e);
            continue;
        }
        size_t p2 = rest.find('\x1f');
        if (p2 == std::string::npos) continue;
        if (rest.substr(0, p2) != "v") continue;
        e.value = rest.substr(p2 + 1);
        entries.push_back(e);
    }
}
