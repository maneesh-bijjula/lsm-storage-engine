#include <iostream>
#include <sstream>
#include <string>

#include "lsm/db.hpp"

int main(int argc, char** argv) {
    const std::string dir = (argc > 1) ? argv[1] : "./data/lsm";
    auto db = lsm::LSMDB::open(dir);

    std::cout << "LSM Storage Engine (data: " << dir << ")\n"
              << "Commands: put <key> <val> | get <key> | del <key> | scan [start] [end] | compact | stats | quit\n";

    std::string line;
    while (std::cout << "> " && std::getline(std::cin, line)) {
        std::istringstream iss(line);
        std::string cmd;
        if (!(iss >> cmd)) continue;

        if (cmd == "quit" || cmd == "exit") {
            break;
        } else if (cmd == "put") {
            std::string key, val;
            if (!(iss >> key) || !std::getline(iss >> std::ws, val)) {
                std::cout << "usage: put <key> <value>\n";
                continue;
            }
            db->put(key, val);
            std::cout << "OK\n";
        } else if (cmd == "get") {
            std::string key;
            if (!(iss >> key)) {
                std::cout << "usage: get <key>\n";
                continue;
            }
            if (auto v = db->get(key); v.has_value()) {
                std::cout << *v << "\n";
            } else {
                std::cout << "(nil)\n";
            }
        } else if (cmd == "del") {
            std::string key;
            if (!(iss >> key)) {
                std::cout << "usage: del <key>\n";
                continue;
            }
            db->del(key);
            std::cout << "OK\n";
        } else if (cmd == "scan") {
            std::string start, end;
            iss >> start >> end;
            for (const auto& [k, v] : db->scan(start, end)) {
                std::cout << k << " = " << v << "\n";
            }
        } else if (cmd == "compact") {
            db->compact_all();
            std::cout << "Compaction complete.\n";
        } else if (cmd == "stats") {
            auto s = db->stats();
            std::cout << "memtable: " << s.memtable_entries << " entries (" << s.memtable_bytes << " B)\n"
                      << "L0: " << s.level_files[0] << " files (" << s.level_bytes[0] << " B)\n"
                      << "L1: " << s.level_files[1] << " files (" << s.level_bytes[1] << " B)\n"
                      << "L2: " << s.level_files[2] << " files (" << s.level_bytes[2] << " B)\n"
                      << "compactions: " << s.compactions_run << "\n"
                      << "bloom: checked=" << s.reads.bloom_checked
                      << " skipped=" << s.reads.bloom_skipped
                      << " blocks_read=" << s.reads.blocks_read << "\n";
        } else {
            std::cout << "unknown command: " << cmd << "\n";
        }
    }
    return 0;
}
