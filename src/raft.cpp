#include "raft.hpp"
#include "lsm.hpp"
#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <chrono>
#include <ctime>
#include <random>
#include <thread>

// ---------------------------------------------------------------------------
// Node registry
// ---------------------------------------------------------------------------

std::map<std::string, class Node*> g_nodes;

Node* findNode(const std::string& id) {
    auto it = g_nodes.find(id);
    return it == g_nodes.end() ? nullptr : it->second;
}

// ---------------------------------------------------------------------------
// Raft log persistence
// ---------------------------------------------------------------------------

static std::string logFilePath(const std::string& dataDir) {
    return dataDir + "/raft.log";
}

std::string serializeLog(const std::vector<LogEntry>& log) {
    std::string out;
    for (const auto& e : log) {
        out += std::to_string(e.term) + " " + std::to_string(e.index) + " " +
               cmdToString(e.cmd) + "\n";
    }
    return out;
}

std::vector<LogEntry> parseLog(const std::string& data) {
    std::vector<LogEntry> out;
    std::istringstream iss(data);
    std::string line;
    while (std::getline(iss, line)) {
        size_t p1 = line.find(' ');
        if (p1 == std::string::npos) continue;
        size_t p2 = line.find(' ', p1 + 1);
        if (p2 == std::string::npos) continue;
        int term = std::stoi(line.substr(0, p1));
        int index = std::stoi(line.substr(p1 + 1, p2 - p1 - 1));
        std::string cmdStr = line.substr(p2 + 1);
        LogEntry e;
        e.term = term;
        e.index = index;
        e.cmd = cmdFromString(cmdStr);
        out.push_back(e);
    }
    return out;
}

// ---------------------------------------------------------------------------
// Node implementation
// ---------------------------------------------------------------------------

Node::Node(const std::string& id, const std::vector<std::string>& peers,
            const std::string& dataDir)
    : id_(id), peers_(peers), dataDir_(dataDir) {
    std::filesystem::create_directories(dataDir);
    lsm_ = std::make_unique<LSM>(dataDir);
    // Load the raft log (if any) and treat all logged entries as committed.
    {
        std::ifstream f(logFilePath(dataDir));
        if (f) {
            std::stringstream ss;
            ss << f.rdbuf();
            std::vector<LogEntry> entries = parseLog(ss.str());
            for (const auto& e : entries) {
                if (e.index == (int)st_.log.size() + 1) st_.log.push_back(e);
            }
            st_.commitIndex = (int)st_.log.size();
            st_.lastApplied = st_.commitIndex;
        }
    }
    g_nodes[id_] = this;
}

Node::~Node() {
    g_nodes.erase(id_);
}

void Node::start() {
    running_ = true;
    watcher_ = std::thread([this]() { runWatcher(); });
}

void Node::stop() {
    running_ = false;
    if (watcher_.joinable()) watcher_.join();
    if (lsm_) {
        lsm_->flush();
        lsm_->compact();
    }
}

// ---------------------------------------------------------------------------
// RPC: RequestVote (invoked on the voter by the candidate)
// ---------------------------------------------------------------------------

bool Node::onRequestVote(int term, const std::string& candidateId,
                         int lastLogIndex, int lastLogTerm) {
    std::lock_guard<std::recursive_mutex> lk(st_.mtx);
    if (term > st_.term) {
        st_.term = term;
        st_.votedFor.clear();
        st_.maxTermSeen = std::max(st_.maxTermSeen, term);
    }
    if (term < st_.term) return false;
    if (!st_.votedFor.empty() && st_.votedFor != candidateId) return false;
    // Check log up-to-date-ness.
    int myLastIndex = (int)st_.log.size();
    int myLastTerm = myLastIndex ? st_.log.back().term : 0;
    if (lastLogTerm > myLastTerm ||
        (lastLogTerm == myLastTerm && lastLogIndex >= myLastIndex)) {
        st_.votedFor = candidateId;
        return true;
    }
    return false;
}

// ---------------------------------------------------------------------------
// RPC: AppendEntries (invoked on the follower by the leader)
// ---------------------------------------------------------------------------

void Node::onAppendEntries(int term, const std::string& leaderId, int leaderCommit,
                           const std::vector<LogEntry>& entries) {
    bool needApply = false;
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        if (term > st_.term) {
            st_.term = term;
            st_.votedFor.clear();
            st_.maxTermSeen = std::max(st_.maxTermSeen, term);
            st_.leader = false; // we were a leader, now a follower
        }
        if (term < st_.term) return; // stale
        if (leaderId.empty()) return;
        st_.leaderId = leaderId;
        // Append any new entries (only if they extend the log contiguously).
        for (const auto& e : entries) {
            if (e.index <= (int)st_.log.size()) continue;
            if (e.index != (int)st_.log.size() + 1) continue; // gap: ignore
            st_.log.push_back(e);
        }
        if (!entries.empty()) saveLog();
        int lastIndex = (int)st_.log.size();
        int upto = std::min(leaderCommit, lastIndex);
        if (upto > st_.commitIndex) st_.commitIndex = upto;
        needApply = (st_.commitIndex > st_.lastApplied);
    }
    if (needApply) applyCommitted();
}

// ---------------------------------------------------------------------------
// Election
// ---------------------------------------------------------------------------

void Node::elect() {
    std::string me = id_;
    int newTerm;
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        if (st_.leader || !st_.leaderId.empty()) return;
        newTerm = std::max(st_.term, st_.maxTermSeen) + 1;
        st_.term = newTerm;
        st_.votedFor = me;
    }
    // Gather votes (no lock held while calling peers).
    int votes = 1;
    int myLastIndex = 0;
    int myLastTerm = 0;
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        myLastIndex = (int)st_.log.size();
        myLastTerm = myLastIndex ? st_.log.back().term : 0;
    }
    for (const std::string& peer : peers_) {
        Node* p = findNode(peer);
        if (!p) continue;
        if (p->onRequestVote(newTerm, me, myLastIndex, myLastTerm)) votes++;
    }
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        if (!st_.leader && votes * 2 > (int)(peers_.size() + 1) &&
            newTerm >= st_.maxTermSeen) {
            st_.leader = true;
            st_.leaderId = me;
        }
    }
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        if (st_.leader && st_.leaderId == me) {
            for (const std::string& peer : peers_) {
                Node* p = findNode(peer);
                if (p) p->onAppendEntries(newTerm, me, st_.commitIndex, {});
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Client-facing helpers
// ---------------------------------------------------------------------------

void Node::ensureLeader() {
    for (int i = 0; i < 500; ++i) {
        std::string leaderId;
        {
            std::lock_guard<std::recursive_mutex> lk(st_.mtx);
            leaderId = st_.leaderId;
        }
        if (!leaderId.empty()) return;
        elect();
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

void Node::submit(const Cmd& cmd) {
    ensureLeader();
    std::string leaderId;
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        leaderId = st_.leaderId;
    }
    if (leaderId.empty()) return;
    if (leaderId != id_) {
        // Forward to the leader.
        Node* leader = findNode(leaderId);
        if (leader) leader->submit(cmd);
        return;
    }
    // We are the leader: append to the log, replicate, then commit.
    std::vector<LogEntry> entries;
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        if (!st_.leader || st_.leaderId != id_) return;
        int index = (int)st_.log.size() + 1;
        LogEntry e;
        e.term = st_.term;
        e.index = index;
        e.cmd = cmd;
        st_.log.push_back(e);
        saveLog();
        entries.push_back(e);
    }
    int term = 0;
    int ci = 0;
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        term = st_.term;
        ci = st_.commitIndex;
    }
    // Replicate the new entries to followers.
    for (const std::string& peer : peers_) {
        Node* p = findNode(peer);
        if (!p) continue;
        std::vector<LogEntry> es = entries;
        p->onAppendEntries(term, id_, ci, es);
    }
    // Commit: an entry can be committed if all replicas have it and its
    // term matches the leader's current term.
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        while (st_.commitIndex < (int)st_.log.size() &&
               st_.log[st_.commitIndex].term == st_.term) {
            st_.commitIndex++;
        }
    }
    applyCommitted();
    // Propagate the new leaderCommit to followers.
    {
        std::lock_guard<std::recursive_mutex> lk(st_.mtx);
        int ci2 = st_.commitIndex;
        int t2 = st_.term;
        std::vector<std::string> peersCopy = peers_;
        for (const std::string& peer : peersCopy) {
            Node* p = findNode(peer);
            if (p) p->onAppendEntries(t2, id_, ci2, {});
        }
    }
}

std::optional<std::string> Node::get(const std::string& key) {
    ensureLeader();
    std::lock_guard<std::recursive_mutex> lk(st_.mtx);
    return lsm_->get(key);
}

bool Node::isLeader() const {
    std::lock_guard<std::recursive_mutex> lk(st_.mtx);
    return st_.leader;
}

const std::string& Node::leaderId() const {
    std::lock_guard<std::recursive_mutex> lk(st_.mtx);
    return st_.leaderId;
}

// ---------------------------------------------------------------------------
// Apply committed entries to the LSM
// ---------------------------------------------------------------------------

void Node::applyCommitted() {
    std::lock_guard<std::recursive_mutex> lk(st_.mtx);
    while (st_.lastApplied < st_.commitIndex) {
        const LogEntry& e = st_.log[st_.lastApplied];
        if (lsm_) lsm_->apply(e.cmd);
        st_.lastApplied++;
        if (lsm_) lsm_->maybeFlush();
    }
}

// ---------------------------------------------------------------------------
// Persist the raft log
// ---------------------------------------------------------------------------

void Node::saveLog() {
    std::lock_guard<std::recursive_mutex> lk(st_.mtx);
    std::ofstream f(logFilePath(dataDir_));
    f << serializeLog(st_.log);
}

// ---------------------------------------------------------------------------
// Watcher thread: heartbeats + election attempts
// ---------------------------------------------------------------------------

void Node::runWatcher() {
    std::mt19937 rng(static_cast<unsigned>(std::time(nullptr)) ^
                    reinterpret_cast<uintptr_t>(this));
    while (running_) {
        int delay = 150 + (int)(rng() % 200); // 150..349 ms
        std::this_thread::sleep_for(std::chrono::milliseconds(delay));
        bool doHeartbeat = false;
        {
            std::lock_guard<std::recursive_mutex> lk(st_.mtx);
            if (st_.leader) {
                doHeartbeat = true;
            } else if (st_.leaderId.empty()) {
                elect();
            }
        }
        if (doHeartbeat) {
            std::vector<std::string> peersCopy = peers_;
            int term;
            int ci;
            {
                std::lock_guard<std::recursive_mutex> lk(st_.mtx);
                term = st_.term;
                ci = st_.commitIndex;
            }
            for (const std::string& peer : peersCopy) {
                Node* p = findNode(peer);
                if (p) p->onAppendEntries(term, id_, ci, {});
            }
        }
    }
}
