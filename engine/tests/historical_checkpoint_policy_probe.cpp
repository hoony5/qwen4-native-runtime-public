// CPU-only regression for the actual Poly conversation checkpoint policy.
// Uses real Conversations<E> and Spill; Fake supplies deterministic state.
#include "conversations.hpp"
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

using strata::poly::CacheOptions;
using strata::poly::Conversations;

struct Fake {
    int64_t pos = 0;
    uint64_t state = 1;
    void reset() { pos = 0; state = 1; }
    size_t state_bytes() const { return sizeof(state); }
    void save_state(uint8_t* p) { std::memcpy(p,&state,sizeof(state)); }
    void load_state(const uint8_t* p,int64_t at) { std::memcpy(&state,p,sizeof(state)); pos=at; }
    size_t row_bytes() const { return 1; }
    void save_rows(int64_t,int64_t,uint8_t*) { throw std::runtime_error("unexpected parking"); }
    void load_rows(const uint8_t*,int64_t,int64_t,int64_t,int64_t) { throw std::runtime_error("unexpected restore"); }
    void eval(const int32_t* tokens,int64_t n) {
        for(int64_t i=0;i<n;++i) { state=(state^uint32_t(tokens[i]))*1099511628211ull; ++pos; }
    }
};

using Ids=std::vector<int32_t>;
static void require(bool ok,const char* why){if(!ok)throw std::runtime_error(why);}
static std::vector<Ids> fixture(const std::string& path){
    std::ifstream f(path); require(bool(f),"fixture unavailable");
    std::vector<Ids> rows;std::string line;
    while(std::getline(f,line)){
        if(line.empty())continue;
        Ids row;size_t off=0;
        while(off<line.size()){
            size_t end=line.find(',',off);
            const auto n=std::stoi(line.substr(off,end-off));require(n>=0&&n<248320,"invalid fixture token");
            row.push_back(n);if(end==std::string::npos)break;off=end+1;
        }
        rows.push_back(std::move(row));
    }
    require(rows.size()==3,"expected shared prefix and two suffixes");
    std::vector<Ids> out;
    for(int i=1;i<=2;++i){out.push_back(rows[0]);out.back().insert(out.back().end(),rows[i].begin(),rows[i].end());}
    return out;
}
static uint64_t expected_state(const Ids& ids,int64_t n){
    Fake f;f.eval(ids.data(),n);return f.state;
}
static int64_t ask(Fake& e,Conversations<Fake>& cache,const Ids& ids,bool reply){
    const int64_t n=ids.size(),from=cache.resume(ids);
    require(e.pos==from&&e.state==expected_state(ids,from),"invalid restored state");
    cache.turn_at(-1);
    for(int64_t i=from;i<n;){
        const bool last=i==n-1;
        const int64_t m=last?1:n-1-i;
        cache.before(i,last);
        if(!last){
            std::vector<std::pair<int64_t,uint8_t*>> due;
            cache.inside(i,m,due);
            int64_t done=0;
            for(const auto& d:due){
                e.eval(ids.data()+i+done,d.first-done);done=d.first;
                if(d.second)e.save_state(d.second);
            }
            e.eval(ids.data()+i+done,m-done);
        }else e.eval(ids.data()+i,m);
        cache.read(ids.data()+i,m);i+=m;
    }
    cache.prompt_was(n);
    require(e.state==expected_state(ids,n),"prompt state mismatch");
    if(reply){const int32_t answer=248000;e.eval(&answer,1);cache.read(&answer,1);}
    return from;
}
struct Case { int ctx;int64_t len,common;std::vector<int64_t> plan,tail;int64_t expected2,expected3,expected4096; };
static int64_t run(const Case& c,const std::vector<Ids>& input,const std::vector<int64_t>& plan,int cap,int64_t stride){
    Fake e;CacheOptions o;o.checkpoints=cap;o.every=stride;o.park_mib=0;o.park_slots=0;
    Conversations<Fake> cache(e,o);
    int64_t last=0;
    for(auto end:plan){
        const Ids prefix(input[1].begin(),input[1].begin()+end);
        const auto at=ask(e,cache,prefix,end==c.len);
        require(at==last,"live-prefix continuation failed");
        last=end;
    }
    return ask(e,cache,input[0],true);
}
int main(int argc,char** argv){
    try{
        require(argc==4,"usage: probe 32k.txt 64k.txt 128k.txt");
        const Case cases[]={
            {32768,25665,25642,{8192,16384,24576,25665},{8192,16384,22528,25665},24576,24576,24576},
            {65536,51215,51192,{8192,16384,24576,32768,40960,49152,51215},{8192,16384,24576,32768,40960,47104,51215},0,4096,49152},
            {131072,102321,102297,{8192,16384,24576,32768,40960,49152,57344,65536,73728,81920,90112,98304,102321},{8192,16384,24576,32768,40960,49152,57344,65536,73728,81920,90112,98304,102321},100352,100352,98304}
        };
        std::printf("{\"ok\":true,\"model_inference\":false,\"production_modified\":false,\"cases\":[");
        for(int i=0;i<3;++i){
            const auto& c=cases[i];const auto ids=fixture(argv[i+1]);
            require(ids[0].size()==size_t(c.len)&&ids[1].size()==size_t(c.len),"fixture length mismatch");
            const auto same=std::mismatch(ids[0].begin(),ids[0].end(),ids[1].begin()).first-ids[0].begin();
            require(same==c.common,"fixture prefix mismatch");
            const auto a=run(c,ids,c.plan,2,2048),b=run(c,ids,c.tail,2,2048),d=run(c,ids,c.plan,3,2048),f=run(c,ids,c.plan,2,4096);
            if(a!=c.expected2||b!=c.expected2||d!=c.expected3||f!=c.expected4096){
                std::fprintf(stderr,"context=%d actual=%lld,%lld,%lld,%lld expected=%lld,%lld,%lld,%lld\n",c.ctx,
                    (long long)a,(long long)b,(long long)d,(long long)f,(long long)c.expected2,(long long)c.expected2,(long long)c.expected3,(long long)c.expected4096);
                throw std::runtime_error("policy counterexample changed");
            }
            std::printf("%s{\"context\":%d,\"prompt_tokens\":%lld,\"common_prefix\":%lld,\"two_marks_stride_2048\":%lld,\"two_marks_tail_stride_2048\":%lld,\"three_marks_stride_2048\":%lld,\"two_marks_stride_4096\":%lld}",i?",":"",c.ctx,(long long)c.len,(long long)same,(long long)a,(long long)b,(long long)d,(long long)f);
        }
        std::printf("]}\n");return 0;
    }catch(const std::exception& e){std::fprintf(stderr,"FAIL: %s\n",e.what());return 1;}
}
