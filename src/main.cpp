#include "raft.hpp"
#include <iostream>
#include <thread>
#include <chrono>
#include <memory>
#include <vector>
#include <string>

int main(int argc, char** argv) {
    int numNodes = 3;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--nodes" && i + 1 < argc) {
            numNodes = std::stoi(argv[++i]);
        }
    }

    std::vector<std::string> ids;
    for (int i = 0; i < numNodes; ++i) ids.push_back("node" + std::to_string(i));

    std::vector<std::unique_ptr<Node>> nodes;
    for (int i = 0; i < numNodes; ++i) {
        std::vector<std::string> peers;
        for (int j = 0; j < numNodes; ++j) {
            if (j != i) peers.push_back(ids[j]);
        }
        auto n = std::make_unique<Node>(ids[i], peers, "data/" + ids[i]);
        nodes.push_back(std::move(n));
    }
    for (auto& n : nodes) n->start();

    // Give the election a moment to settle.
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    Node* client = nodes[0].get();

    std::string line;
    while (std::getline(std::cin, line)) {
        while (!line.empty() && (line.back() == '\r' || line.back() == '\n')) {
            line.pop_back();
        }
        if (line.empty()) continue;
        size_t sp = line.find(' ');
        std::string cmd = (sp == std::string::npos) ? line : line.substr(0, sp);
        std::string rest =
            (sp == std::string::npos) ? std::string() : line.substr(sp + 1);
        if (cmd == "quit") break;
        if (cmd == "put") {
            size_t p = rest.find(' ');
            std::string key, value;
            if (p == std::string::npos) {
                key = rest;
            } else {
                key = rest.substr(0, p);
                value = rest.substr(p + 1);
            }
            client->submit(Cmd{CmdKind::Put, key, value});
            std::cout << "OK" << std::endl;
        } else if (cmd == "get") {
            std::string key = rest;
            auto v = client->get(key);
            if (v) std::cout << *v << std::endl;
            else std::cout << "(nil)" << std::endl;
        } else if (cmd == "del") {
            std::string key = rest;
            client->submit(Cmd{CmdKind::Del, key, ""});
            std::cout << "OK" << std::endl;
        } else {
            std::cout << "unknown command: " << cmd << std::endl;
        }
    }

    for (auto& n : nodes) n->stop();
    return 0;
}
