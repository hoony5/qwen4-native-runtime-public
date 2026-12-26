// Offline bridge: reuse the unchanged upstream DFA compiler and serializer.
#include "qwen4_policy.hpp"
#include <fstream>
#include <iostream>
#include <string_view>

using namespace qwen4::policy;
constexpr uint32_t V = 248320;
constexpr size_t CP_COUNT = 0x110000;

template<class T>
void read(std::ifstream& in, T* data, size_t count) {
    if (!in.read(reinterpret_cast<char*>(data), count * sizeof(T)))
        throw std::runtime_error("truncated policy compiler input");
}

int main() {
    static_assert(std::endian::native == std::endian::little);
    try {
        std::ifstream in("policy-input.bin", std::ios::binary);
        char magic[8];
        read(in, magic, sizeof(magic));
        if (std::string_view(magic, 8) != std::string_view("Q4IN\x01\0\0\0", 8))
            throw std::runtime_error("bad policy compiler input magic");
        uint32_t size;
        read(in, &size, 1);
        if (size > 16 * 1024 * 1024) throw std::runtime_error("token byte limit");
        std::vector<uint8_t> classes(CP_COUNT), kinds(V), bytes(size);
        std::vector<uint32_t> offsets(V + 1);
        read(in, classes.data(), classes.size());
        read(in, kinds.data(), kinds.size());
        read(in, offsets.data(), offsets.size());
        read(in, bytes.data(), bytes.size());
        if (in.peek() != std::char_traits<char>::eof() || offsets.front() != 0 ||
            offsets.back() != size || !std::is_sorted(offsets.begin(), offsets.end()) ||
            std::any_of(classes.begin(), classes.end(), [](uint8_t c) { return c != 0 && c != 1 && c != 2 && c != 5; }))
            throw std::runtime_error("invalid policy compiler input");
        const uint32_t eos[] = {248044, 248046};
        const auto policy = CompiledPolicy::compile(ByteDfa::build(classes.data(), 2), V,
            offsets.data(), bytes.data(), kinds.data(), eos, 2);
        const auto table = policy.serialize();
        const auto reopened = CompiledPolicy::deserialize(table.data(), table.size());
        if (reopened.serialize() != table) throw std::runtime_error("policy roundtrip mismatch");
        std::ofstream out("ko.q4lp", std::ios::binary);
        out.write(reinterpret_cast<const char*>(table.data()), table.size());
        out.close();
        if (!out) throw std::runtime_error("policy write failed");
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "compile-policy: " << e.what() << '\n';
        return 1;
    }
}
