#include <iomanip>
#include <iostream>
#include <map>
#include <sstream>
#include <string>

#include "lsm/db.hpp"

int main(int argc, char** argv) {
    const std::string dir = (argc > 1) ? argv[1] : "./data/lsm";
    auto db = lsm::LSMDB::open(dir);
    std::map<int, lsm::Snapshot> snaps;
    int next_snap_id = 1;

    std::cout << "LSM Storage Engine v2 (data: " << dir << ")\n"
              << "Commands: put <k> <v> | get <k> | del <k> | scan [start] [end] | snap | gets <id> <k> | dropsnap <id> | compact | stats | quit\n";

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
        } else if (cmd == "snap") {
            const int id = next_snap_id++;
            auto snap = db->snapshot();
            const uint64_t seq = snap.seq();
            snaps.emplace(id, std::move(snap));
            std::cout << "snapshot #" << id << " (seq=" << seq << ")\n";
        } else if (cmd == "gets") {
            int id = 0;
            std::string key;
            if (!(iss >> id >> key)) {
                std::cout << "usage: gets <snapshot_id> <key>\n";
                continue;
            }
            auto it = snaps.find(id);
            if (it == snaps.end()) {
                std::cout << "unknown snapshot #" << id << "\n";
                continue;
            }
            if (auto v = db->get(key, &it->second); v.has_value()) {
                std::cout << *v << "\n";
            } else {
                std::cout << "(nil)\n";
            }
        } else if (cmd == "dropsnap") {
            int id = 0;
            if (!(iss >> id)) {
                std::cout << "usage: dropsnap <snapshot_id>\n";
                continue;
            }
            snaps.erase(id);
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
            const double total_bc = static_cast<double>(s.block_cache.hits + s.block_cache.misses);
            const double hit_pct = total_bc > 0 ? (100.0 * static_cast<double>(s.block_cache.hits) / total_bc) : 0.0;
            std::cout << std::fixed << std::setprecision(1)
                      << "seq: " << s.current_seq << " (active_snapshots: " << s.active_snapshots << ")\n"
                      << "memtable: " << s.memtable_entries << " entries (" << s.memtable_bytes << " B)\n"
                      << "L0: " << s.level_files[0] << " files (" << s.level_bytes[0] << " B)\n"
                      << "L1: " << s.level_files[1] << " files (" << s.level_bytes[1] << " B)\n"
                      << "L2: " << s.level_files[2] << " files (" << s.level_bytes[2] << " B)\n"
                      << "compactions: " << s.compactions_run << "\n"
                      << "bloom: checked=" << s.reads.bloom_checked
                      << " skipped=" << s.reads.bloom_skipped
                      << " blocks_read=" << s.reads.blocks_read << "\n"
                      << "block_cache: hits=" << s.block_cache.hits
                      << " misses=" << s.block_cache.misses
                      << " hit_rate=" << hit_pct << "% evictions=" << s.block_cache.evictions
                      << " used=" << s.block_cache.used_bytes << "/" << s.block_cache.capacity_bytes << " B\n";
        } else {
            std::cout << "unknown command: " << cmd << "\n";
        }
    }
    return 0;
}
