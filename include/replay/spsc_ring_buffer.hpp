#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <type_traits>

namespace replay {

// Lock-free Single-Producer Single-Consumer (SPSC) bounded ring buffer.
//   - Power-of-two capacity replaces modulo with bitmask (`& kMask`).
//   - Cache-line padding (`alignas(64)`) prevents false sharing between producer & consumer.
//   - Cached remote indices eliminate cross-core cache-line reads on the common non-full/non-empty path.
//   - Acquire/release ordering establishes exact happens-before for every slot transfer.
template <typename T, std::size_t Capacity>
class SpscRingBuffer {
    static_assert((Capacity >= 2) && ((Capacity & (Capacity - 1)) == 0),
                  "Capacity must be a power of two >= 2");
    static_assert(std::is_nothrow_move_assignable_v<T> || std::is_trivially_copyable_v<T>);

public:
    bool try_push(const T& item) noexcept {
        const std::size_t head = head_.load(std::memory_order_relaxed);
        const std::size_t next = head + 1;
        if (next - cached_tail_ > Capacity) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (next - cached_tail_ > Capacity) {
                return false;
            }
        }
        buffer_[head & kMask] = item;
        head_.store(next, std::memory_order_release);
        return true;
    }

    bool try_pop(T& out) noexcept {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == cached_head_) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail == cached_head_) {
                return false;
            }
        }
        out = buffer_[tail & kMask];
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    [[nodiscard]] bool empty() const noexcept {
        return head_.load(std::memory_order_acquire) == tail_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::size_t size_approx() const noexcept {
        return head_.load(std::memory_order_acquire) - tail_.load(std::memory_order_acquire);
    }

private:
    static constexpr std::size_t kMask = Capacity - 1;

    // Producer-owned cache line
    alignas(64) std::atomic<std::size_t> head_{0};
    std::size_t cached_tail_{0};

    // Consumer-owned cache line
    alignas(64) std::atomic<std::size_t> tail_{0};
    std::size_t cached_head_{0};

    // Ring buffer storage on its own cache line
    alignas(64) std::array<T, Capacity> buffer_{};
};

}  // namespace replay
