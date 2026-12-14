#pragma once

#include <string>
#include <vector>
#include <optional>

// ---------------------------------------------------------------------------
// KV command types
// ---------------------------------------------------------------------------

enum class CmdKind { Put, Del, Nop };

struct Cmd {
    CmdKind kind = CmdKind::Nop;
    std::string key;
    std::string value;
};

// A log entry as stored in the raft log.
struct LogEntry {
    int term = 0;
    int index = 0; // 1-based
    Cmd cmd;
};

// ---------------------------------------------------------------------------
// Command serialization for the raft log.
// A command is stored as one line: "P<US>key<US>value" | "D<US>key" | "N"
// where <US> is unit separator '\x1f'.
// ---------------------------------------------------------------------------

inline std::string cmdToString(const Cmd& c) {
    switch (c.kind) {
        case CmdKind::Put:
            return "P" + std::string(1, '\x1f') + c.key + std::string(1, '\x1f') + c.value;
        case CmdKind::Del:
            return "D" + std::string(1, '\x1f') + c.key;
        default:
            return "N";
    }
}

inline Cmd cmdFromString(const std::string& s) {
    Cmd c;
    if (s.empty() || s == "N") {
        c.kind = CmdKind::Nop;
        return c;
    }
    char kind = s[0];
    size_t p1 = s.find('\x1f');
    if (p1 == std::string::npos) return c;
    if (kind == 'P') {
        c.kind = CmdKind::Put;
        size_t p2 = s.find('\x1f', p1 + 1);
        if (p2 == std::string::npos) return c;
        c.key = s.substr(p1 + 1, p2 - p1 - 1);
        c.value = s.substr(p2 + 1);
    } else if (kind == 'D') {
        c.kind = CmdKind::Del;
        c.key = s.substr(p1 + 1);
    }
    return c;
}
