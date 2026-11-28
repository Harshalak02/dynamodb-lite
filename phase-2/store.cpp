#include "store.h"
#include <sys/stat.h>
#include <sys/types.h>
#include <cerrno>
#include <cstring>
#include <iostream>

namespace dynamolite {

namespace {
bool ensure_dir(const std::string& dir) {
    if (::mkdir(dir.c_str(), 0755) == 0) return true;
    return errno == EEXIST;
}
} // namespace

Store::Store(std::string dir, std::unique_ptr<Wal> wal, Options opts)
    : dir_(std::move(dir)), wal_(std::move(wal)), opts_(opts) {}

Store::~Store() { close(); }

std::unique_ptr<Store> Store::open(const std::string& dir, const Options& opts) {
    if (!ensure_dir(dir)) {
        std::cerr << "store: cannot create dir " << dir << ": "
                  << std::strerror(errno) << "\n";
        return nullptr;
    }

    auto wal = Wal::open(dir + "/wal.log", opts.sync_on_write);
    if (!wal) return nullptr;

    // Hold the raw pointer: we need the Wal during replay, before the Store
    // object exists to own it.
    Wal* wal_raw = wal.get();
    auto store = std::unique_ptr<Store>(new Store(dir, std::move(wal), opts));

    // ---- RECOVERY ----
    // Rebuild the entire in-memory table by replaying the log from byte zero.
    // Records are applied in write order, so later operations naturally
    // overwrite earlier ones and tombstones erase what came before them.
    // This is the whole of crash recovery. There is no separate "repair" path.
    ReplayStats rs = wal_raw->replay([&store](const Record& rec) {
        if (rec.op == Op::Put) {
            store->table_[rec.key] = rec.value;
        } else {
            store->table_.erase(rec.key);
        }
        store->log_records_++;
    });

    if (rs.records_applied > 0 || rs.truncated_tail || rs.found_corruption) {
        std::cerr << "store: recovered " << rs.records_applied << " records, "
                  << store->table_.size() << " live keys, last_seq=" << rs.last_seq;
        if (rs.truncated_tail)   std::cerr << " [discarded partial record at tail]";
        if (rs.found_corruption) std::cerr << " [!! CHECKSUM FAILURE — log truncated]";
        std::cerr << "\n";
    }

    return store;
}

uint64_t Store::put(const std::string& key, const std::string& value) {
    if (key.empty()) return 0;
    std::lock_guard<std::mutex> lock(mu_);

    // STEP 1+2: durable first. If this fails or the process dies here, the
    // client never sees success and the table was never modified. Consistent.
    uint64_t seq = wal_->append(Op::Put, key, value);
    if (seq == 0) return 0;

    // STEP 3: only now does the write become visible to readers.
    table_[key] = value;
    log_records_++;
    puts_++;

    maybe_compact();
    return seq; // STEP 4: caller may now tell the client "ok"
}

std::optional<std::string> Store::get(const std::string& key) {
    std::lock_guard<std::mutex> lock(mu_);
    gets_++;
    auto it = table_.find(key);
    if (it == table_.end()) return std::nullopt;
    return it->second;
}

bool Store::del(const std::string& key) {
    if (key.empty()) return false;
    std::lock_guard<std::mutex> lock(mu_);

    const bool existed = table_.count(key) > 0;

    // We log the tombstone even when the key is absent. It costs a record, but
    // it keeps the log a complete, replayable history of every operation the
    // store accepted. In Phase 2 that history is what we ship to followers, and
    // a follower that silently skipped a no-op delete would diverge from the
    // leader's record count and sequence numbering.
    uint64_t seq = wal_->append(Op::Delete, key, "");
    if (seq == 0) return false;

    table_.erase(key);
    log_records_++;
    deletes_++;

    maybe_compact();
    return existed;
}

std::vector<std::string> Store::keys(const std::string& start,
                                     const std::string& end) const {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<std::string> out;

    auto it  = start.empty() ? table_.begin() : table_.lower_bound(start);
    auto fin = end.empty()   ? table_.end()   : table_.lower_bound(end);

    for (; it != fin; ++it) out.push_back(it->first);
    return out;
}

void Store::maybe_compact() {
    // Caller must already hold mu_.
    if (opts_.compact_threshold_bytes == 0) return;
    if (wal_->size_bytes() < opts_.compact_threshold_bytes) return;
    if (log_records_ == 0) return;

    // How much of the log is dead weight? Every record beyond one-per-live-key
    // is a superseded PUT or a tombstone — real bytes on disk that replay has to
    // chew through on every single startup, for no benefit.
    const double live  = static_cast<double>(table_.size());
    const double total = static_cast<double>(log_records_);
    const double garbage_ratio = 1.0 - (live / total);

    if (garbage_ratio < opts_.compact_garbage_ratio) return;

    // Inline compaction blocks writes for its duration. Acceptable at this size;
    // a production engine does this on a background thread. Noting the shortcut
    // because "compaction pauses" are a real and famous operational problem.
    std::vector<Record> live_records;
    live_records.reserve(table_.size());
    for (const auto& [k, v] : table_) {
        Record r;
        r.op = Op::Put;
        r.key = k;
        r.value = v;
        live_records.push_back(std::move(r));
    }

    if (wal_->replace_with(live_records)) {
        log_records_ = live_records.size();
        compactions_++;
    }
}

bool Store::compact() {
    std::lock_guard<std::mutex> lock(mu_);
    std::vector<Record> live_records;
    live_records.reserve(table_.size());
    for (const auto& [k, v] : table_) {
        Record r;
        r.op = Op::Put;
        r.key = k;
        r.value = v;
        live_records.push_back(std::move(r));
    }
    if (!wal_->replace_with(live_records)) return false;
    log_records_ = live_records.size();
    compactions_++;
    return true;
}

Stats Store::stats() const {
    std::lock_guard<std::mutex> lock(mu_);
    Stats s;
    s.live_keys   = table_.size();
    s.log_records = log_records_;
    s.log_bytes   = wal_->size_bytes();
    s.last_seq    = wal_->last_seq();
    s.puts        = puts_;
    s.deletes     = deletes_;
    s.gets        = gets_;
    s.compactions = compactions_;
    return s;
}

void Store::close() {
    std::lock_guard<std::mutex> lock(mu_);
    if (wal_) {
        wal_->sync();
        wal_.reset();
    }
}

} // namespace dynamolite
