#pragma once
#include <string>

namespace dynamolite {

// A half-open key interval: [start, end).
//
// WHY HALF-OPEN AND NOT CLOSED?
// Because adjacent partitions must tile the keyspace with no gaps and no
// overlaps. With [start, end) the boundary key belongs to exactly one side:
//
//     P1 = ["",    "dog")      P2 = ["dog", "")
//
// "dog" lives in P2 and nowhere else. If ranges were closed on both ends,
// every boundary key would belong to two partitions, and two partitions would
// each think they own the write. That is a correctness bug, not a style choice.
//
// EMPTY STRING MEANS UNBOUNDED.
// start == "" -> no lower bound (this is the first partition)
// end   == "" -> no upper bound (this is the last partition)
//
// This works cleanly for `start` because "" sorts before every other string, so
// "unbounded below" and "starts at the smallest possible key" are the same
// thing. It does NOT work that way for `end`, which is why contains() has to
// special-case it rather than just comparing.
struct KeyRange {
    std::string start;  // inclusive; "" = unbounded
    std::string end;    // exclusive; "" = unbounded

    KeyRange() = default;
    KeyRange(std::string s, std::string e) : start(std::move(s)), end(std::move(e)) {}

    // The whole keyspace — what the very first partition owns.
    static KeyRange everything() { return KeyRange("", ""); }

    bool contains(const std::string& key) const {
        if (!start.empty() && key < start) return false;
        if (!end.empty()   && key >= end)  return false;
        return true;
    }

    // Does this range share any key with `other`? Used to find which partitions
    // a multi-partition scan needs to visit.
    bool overlaps(const KeyRange& other) const {
        if (!end.empty() && !other.start.empty() && end <= other.start) return false;
        if (!other.end.empty() && !start.empty() && other.end <= start) return false;
        return true;
    }

    // A midpoint is only a legal split point if it lands strictly inside the
    // range. Splitting at the start boundary would produce an empty left half
    // and a right half identical to the original — an infinite loop waiting to
    // happen when a "hot partition" splitter retries.
    bool valid_split_point(const std::string& mid) const {
        if (mid.empty()) return false;
        if (!start.empty() && mid <= start) return false;
        if (!end.empty()   && mid >= end)   return false;
        if (start.empty()  && mid.empty())  return false;
        return true;
    }

    std::string to_string() const {
        return "[" + (start.empty() ? "-inf" : start) + ", "
                   + (end.empty()   ? "+inf" : end)   + ")";
    }

    bool operator==(const KeyRange& o) const {
        return start == o.start && end == o.end;
    }
};

} // namespace dynamolite
