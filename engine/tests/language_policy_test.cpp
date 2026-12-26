// Actual pinned Q4LP table plus synthetic logits: no model-quality claim.
#include "language_policy.hpp"
#include <cassert>
#include <iostream>
#include <string>
using namespace strata::poly;
int main() {
    const auto& table = load_ko_policy();
    assert(table.vocab_size == 248320);
    auto find = [&](const std::string& bytes) {
        for (uint32_t i=0; i<table.vocab_size; ++i)
            if (table.tok_types[i] == 1 &&
                std::string(reinterpret_cast<const char*>(table.tok_bytes.data()+table.tok_offsets[i]),
                            table.tok_offsets[i+1]-table.tok_offsets[i]) == bytes) return i;
        throw std::runtime_error("fixture token missing");
    };
    // Hex UTF-8 literals avoid source/codepage dependence.
    const auto latin=find("A"), hang=find("\xed\x95\x9c"), han=find("\xe4\xb8\x89");
    const auto partial_ko=find("\xed\x99"), partial_han=find("\xe4\xb8"), tail=find("\x89");
    std::vector<float> logits(table.vocab_size,-100.f);
    LanguagePolicySession session(table,{248068,248069});
    logits[latin]=3; logits[hang]=2; logits[han]=10;
    auto m=session.mask(logits.data(),(int)table.vocab_size,5);
    assert(std::isinf(m[han])&&m[han]<0&&m[hang]>m[latin]);
    session.commit(hang,5);
    assert(session.root());
    // No recovery boost when valid token already wins.
    logits[han]=0; logits[latin]=5; logits[hang]=2;
    m=session.mask(logits.data(),(int)table.vocab_size,4);
    assert(m[hang]==2&&m[latin]==5);
    session.commit(latin,4);
    // The shared continuation byte is legal only for the Korean prefix.
    m=session.mask(logits.data(),(int)table.vocab_size,3);
    assert(std::isfinite(m[partial_ko]));
    assert(!std::isfinite(m[partial_han]));
    session.commit(partial_ko,3); assert(!session.root());
    m=session.mask(logits.data(),(int)table.vocab_size,2);
    assert(std::isfinite(m[tail])&&!std::isfinite(m[248069])&&!std::isfinite(m[248046]));
    session.commit(tail,2); assert(session.root());
    m=session.mask(logits.data(),(int)table.vocab_size,0);
    assert(!std::isfinite(m[partial_ko])&&std::isfinite(m[248046]));
    bool denied=false;try{session.commit(han,0);}catch(...){denied=true;}assert(denied);
    session.commit(248046,0);
    // A new request starts at root and preserves reasoning close token.
    LanguagePolicySession next(table,{248069});
    m=next.mask(logits.data(),(int)table.vocab_size,0);
    assert(std::isfinite(m[248069])); next.commit(248069,0);
    std::fill(logits.begin(),logits.end(),-std::numeric_limits<float>::infinity());
    denied=false;try{next.mask(logits.data(),(int)table.vocab_size,0);}catch(...){denied=true;}assert(denied);
    std::cout<<"PASS: Han suppression, margin recovery, UTF-8 split, control/EOS, budget, rejection and isolation\n";
}
