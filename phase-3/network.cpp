#include "network.h"
#include "raft.h"

#include <chrono>
#include <random>
#include <thread>

namespace dynamolite {

namespace {
double random_unit() {
    static thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_real_distribution<double> d(0.0, 1.0);
    return d(rng);
}
} // namespace

// A Transport bound to one sender. Delivering a message means calling the
// destination node's handler directly on the caller's thread — which is exactly
// why RaftNode must never hold its own lock while sending.
class NetTransport : public Transport {
public:
    NetTransport(Network* net, std::string from)
        : net_(net), from_(std::move(from)) {}

    bool send_request_vote(const std::string& to, const RequestVoteArgs& args,
                           RequestVoteReply& reply) override {
        RaftNode* dest = precheck(to);
        if (!dest) return false;
        reply = dest->handle_request_vote(args);
        return true;
    }

    bool send_append_entries(const std::string& to, const AppendEntriesArgs& args,
                             AppendEntriesReply& reply) override {
        RaftNode* dest = precheck(to);
        if (!dest) return false;
        reply = dest->handle_append_entries(args);
        return true;
    }

    bool send_install_snapshot(const std::string& to, const InstallSnapshotArgs& args,
                               InstallSnapshotReply& reply) override {
        RaftNode* dest = precheck(to);
        if (!dest) return false;
        reply = dest->handle_install_snapshot(args);
        return true;
    }

private:
    // Shared gate: reachability, random drops, and injected latency.
    RaftNode* precheck(const std::string& to) {
        int delay = 0;
        {
            std::lock_guard<std::mutex> lock(net_->mu_);
            net_->sent_++;
            delay = net_->delay_ms_;

            if (!reachable_locked(to)) { net_->dropped_++; return nullptr; }
            if (net_->drop_rate_ > 0.0 && random_unit() < net_->drop_rate_) {
                net_->dropped_++;
                return nullptr;
            }
        }
        if (delay > 0) std::this_thread::sleep_for(std::chrono::milliseconds(delay));

        std::lock_guard<std::mutex> lock(net_->mu_);
        auto it = net_->nodes_.find(to);
        return it == net_->nodes_.end() ? nullptr : it->second;
    }

    bool reachable_locked(const std::string& to) const {
        if (net_->disconnected_.count(from_) || net_->disconnected_.count(to)) return false;
        if (net_->blocked_.count({from_, to})) return false;
        return true;
    }

    Network*    net_;
    std::string from_;
};

void Network::add(const std::string& id, RaftNode* node) {
    std::lock_guard<std::mutex> lock(mu_);
    nodes_[id] = node;
    // Do NOT replace an existing transport. The node was handed a raw pointer
    // to it at construction; destroying and recreating it here would leave that
    // pointer dangling, and the first election would segfault.
    if (!transports_.count(id)) {
        transports_[id] = std::make_unique<NetTransport>(this, id);
    }
}

Transport* Network::transport_for(const std::string& id) {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = transports_.find(id);
    if (it != transports_.end()) return it->second.get();
    transports_[id] = std::make_unique<NetTransport>(this, id);
    return transports_[id].get();
}

RaftNode* Network::find(const std::string& id) const {
    auto it = nodes_.find(id);
    return it == nodes_.end() ? nullptr : it->second;
}

void Network::disconnect(const std::string& id) {
    std::lock_guard<std::mutex> lock(mu_);
    disconnected_.insert(id);
}

void Network::reconnect(const std::string& id) {
    std::lock_guard<std::mutex> lock(mu_);
    disconnected_.erase(id);
}

void Network::partition(const std::vector<std::string>& a,
                        const std::vector<std::string>& b) {
    std::lock_guard<std::mutex> lock(mu_);
    // Block every cross-group pair in both directions. Within a group,
    // communication continues normally — which is what makes this a partition
    // rather than a set of crashes, and what makes split brain possible in a
    // system without proper consensus.
    for (const auto& x : a) {
        for (const auto& y : b) {
            blocked_.insert({x, y});
            blocked_.insert({y, x});
        }
    }
}

void Network::heal() {
    std::lock_guard<std::mutex> lock(mu_);
    blocked_.clear();
    disconnected_.clear();
    drop_rate_ = 0.0;
    delay_ms_  = 0;
}

void Network::set_drop_rate(double rate) {
    std::lock_guard<std::mutex> lock(mu_);
    drop_rate_ = rate;
}

void Network::set_delay_ms(int ms) {
    std::lock_guard<std::mutex> lock(mu_);
    delay_ms_ = ms;
}

bool Network::can_reach(const std::string& from, const std::string& to) const {
    std::lock_guard<std::mutex> lock(mu_);
    if (disconnected_.count(from) || disconnected_.count(to)) return false;
    return blocked_.count({from, to}) == 0;
}

uint64_t Network::messages_sent() const {
    std::lock_guard<std::mutex> lock(mu_);
    return sent_;
}

uint64_t Network::messages_dropped() const {
    std::lock_guard<std::mutex> lock(mu_);
    return dropped_;
}

void Network::reset_counters() {
    std::lock_guard<std::mutex> lock(mu_);
    sent_ = 0;
    dropped_ = 0;
}

} // namespace dynamolite
