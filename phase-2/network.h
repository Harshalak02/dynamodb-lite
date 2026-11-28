#pragma once
#include "transport.h"
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace dynamolite {

class RaftNode;

// An in-process network that can be broken on demand.
//
// WHY NOT JUST USE REAL SOCKETS FOR THE TESTS?
// Because the interesting Raft failures are about TIMING, and timing over real
// sockets is not reproducible. "Cut the leader off from both followers at the
// exact moment it has replicated an entry to one of them but not the other" is
// a scenario you can describe precisely and arrange precisely here, and cannot
// arrange reliably with iptables and sleep().
//
// This is the same approach MIT's 6.5840 labs use, and for the same reason: a
// consensus bug that only appears under a specific partition at a specific
// moment is exactly the bug you need a deterministic test for.
//
// The TCP transport ships alongside this for real multi-process runs. Raft
// cannot tell them apart.
class Network {
public:
    void add(const std::string& id, RaftNode* node);

    // A Transport view scoped to one sender, so it knows who "from" is.
    Transport* transport_for(const std::string& id);

    // ---- fault injection ----

    // Cut one node off completely: it sends nothing and receives nothing.
    // Models a crashed machine or a severed link, which are indistinguishable
    // from the rest of the cluster's point of view.
    void disconnect(const std::string& id);
    void reconnect(const std::string& id);

    // Split the cluster into two groups that cannot talk to each other, but can
    // talk within themselves. This is the real network partition scenario, and
    // the one that produces split brain in systems that get consensus wrong.
    void partition(const std::vector<std::string>& group_a,
                   const std::vector<std::string>& group_b);

    void heal();

    // Drop a fraction of messages at random, to shake out assumptions about
    // delivery. Raft must still converge, just more slowly.
    void set_drop_rate(double rate);

    // Add latency to every message.
    void set_delay_ms(int ms);

    bool can_reach(const std::string& from, const std::string& to) const;

    uint64_t messages_sent() const;
    uint64_t messages_dropped() const;
    void     reset_counters();

private:
    friend class NetTransport;

    RaftNode* find(const std::string& id) const;

    mutable std::mutex mu_;
    std::map<std::string, RaftNode*> nodes_;
    std::map<std::string, std::unique_ptr<Transport>> transports_;

    std::set<std::string> disconnected_;
    // Pairs that cannot communicate, stored both ways for symmetry.
    std::set<std::pair<std::string, std::string>> blocked_;

    double drop_rate_ = 0.0;
    int    delay_ms_  = 0;

    mutable uint64_t sent_ = 0;
    mutable uint64_t dropped_ = 0;
};

} // namespace dynamolite
