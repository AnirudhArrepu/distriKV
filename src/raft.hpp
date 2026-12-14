#pragma once

#include "common.hpp"
#include <string>
#include <vector>
#include <memory>
#include <map>
#include <mutex>
#include <thread>

class LSM;

// Registry of all live nodes (single process, in-memory).
extern std::map<std::string, class Node*> g_nodes;

class Node;

Node* findNode(const std::string& id);

class Node {
public:
    Node(const std::string& id, const std::vector<std::string>& peers, const std::string& dataDir);
    ~Node();

    void start();
    void stop();

    // Client API: submit a command (blocks until replicated+committed+applied).
    void submit(const Cmd& cmd);
    // Read a key from the local LSM (after ensuring leadership is known).
    std::optional<std::string> get(const std::string& key);

    bool isLeader() const;
    const std::string& leaderId() const;

    // Raft RPC handlers (invoked directly by peer nodes).
    bool onRequestVote(int term, const std::string& candidateId, int lastLogIndex, int lastLogTerm);
    void onAppendEntries(int term, const std::string& leaderId, int leaderCommit,
                         const std::vector<LogEntry>& entries);

private:
    struct State {
        mutable std::recursive_mutex mtx;
        int term = 0;
        int maxTermSeen = 0;
        std::string votedFor; // empty = no vote
        std::string leaderId; // empty = no known leader
        bool leader = false;
        std::vector<LogEntry> log; // log[i-1] has index i
        int commitIndex = 0;
        int lastApplied = 0;
    };

    std::string id_;
    std::vector<std::string> peers_;
    std::string dataDir_;
    std::unique_ptr<LSM> lsm_;
    State st_;
    std::thread watcher_;
    bool running_ = false;

    void runWatcher();
    void elect();
    void ensureLeader();
    void applyCommitted();
    void saveLog();
};
