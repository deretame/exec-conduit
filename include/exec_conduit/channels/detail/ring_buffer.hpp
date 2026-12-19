#pragma once

#include <cstddef>
#include <memory>
#include <utility>

namespace exec_conduit::detail {

// Fixed-capacity contiguous circular buffer supporting move-only and
// non-default-constructible element types with zero per-item heap allocation.
template <typename T> class RingBuffer {
  public:
    RingBuffer() = default;

    explicit RingBuffer(std::size_t capacity) : cap_(capacity) {
        if (cap_ > 0) {
            std::allocator<T> alloc;
            data_ = alloc.allocate(cap_);
        }
    }

    RingBuffer(const RingBuffer &) = delete;
    RingBuffer &operator=(const RingBuffer &) = delete;

    RingBuffer(RingBuffer &&other) noexcept
        : data_(other.data_), cap_(other.cap_), head_(other.head_), size_(other.size_) {
        other.data_ = nullptr;
        other.cap_ = 0;
        other.head_ = 0;
        other.size_ = 0;
    }

    RingBuffer &operator=(RingBuffer &&other) noexcept {
        if (this != &other) {
            destroy_and_deallocate();
            data_ = other.data_;
            cap_ = other.cap_;
            head_ = other.head_;
            size_ = other.size_;
            other.data_ = nullptr;
            other.cap_ = 0;
            other.head_ = 0;
            other.size_ = 0;
        }
        return *this;
    }

    ~RingBuffer() { destroy_and_deallocate(); }

    bool empty() const noexcept { return size_ == 0; }
    std::size_t size() const noexcept { return size_; }
    std::size_t capacity() const noexcept { return cap_; }

    void push_back(T value) {
        std::size_t tail = head_ + size_;
        if (tail >= cap_) {
            tail -= cap_;
        }
        std::construct_at(data_ + tail, std::move(value));
        ++size_;
    }

    T pop_front() {
        T out = std::move(data_[head_]);
        std::destroy_at(data_ + head_);
        if (++head_ == cap_) {
            head_ = 0;
        }
        --size_;
        return out;
    }

    T &operator[](std::size_t index) noexcept {
        std::size_t idx = head_ + index;
        if (idx >= cap_) {
            idx -= cap_;
        }
        return data_[idx];
    }

    const T &operator[](std::size_t index) const noexcept {
        std::size_t idx = head_ + index;
        if (idx >= cap_) {
            idx -= cap_;
        }
        return data_[idx];
    }

  private:
    void destroy_and_deallocate() noexcept {
        if (data_ == nullptr) {
            return;
        }
        for (std::size_t i = 0; i < size_; ++i) {
            std::size_t idx = head_ + i;
            if (idx >= cap_) {
                idx -= cap_;
            }
            std::destroy_at(data_ + idx);
        }
        std::allocator<T> alloc;
        alloc.deallocate(data_, cap_);
        data_ = nullptr;
        cap_ = 0;
        head_ = 0;
        size_ = 0;
    }

    T *data_{nullptr};
    std::size_t cap_{0};
    std::size_t head_{0};
    std::size_t size_{0};
};

} // namespace exec_conduit::detail
