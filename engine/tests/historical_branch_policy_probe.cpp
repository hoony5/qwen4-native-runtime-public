// Exercise the real isolated opt-in Conversations policy, not model inference.
#include "conversations.hpp"
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

using strata::poly::CacheOptions;
using strata::poly::Conversations;
using Ids=std::vector<int32_t>;
static void require(bool b,const char* msg){if(!b)throw std::runtime_error(msg);}
struct Fake {
    int64_t pos=0;uint64_t state=1;
    void reset(){pos=0;state=1;}
    size_t state_bytes()const{return sizeof(state);}
    void save_state(uint8_t* p){std::memcpy(p,&state,sizeof(state));}
    void load_state(const uint8_t* p,int64_t at){std::memcpy(&state,p,sizeof(state));pos=at;}
    size_t row_bytes()const{return 1;}
    void save_rows(int64_t,int64_t,uint8_t*){throw std::runtime_error("unexpected park");}
    void load_rows(const uint8_t*,int64_t,int64_t,int64_t,int64_t){throw std::runtime_error("unexpected parked restore");}
    void eval(const int32_t* t,int64_t n){for(int64_t i=0;i<n;++i){state=(state^uint32_t(t[i]))*1099511628211ull;++pos;}}
};
static uint64_t state_at(const Ids& ids,int64_t n){Fake e;e.eval(ids.data(),n);return e.state;}
struct Trial {
    Fake e;Conversations<Fake> cache;
    explicit Trial(bool enabled,int cap):cache(e,[&]{CacheOptions o;o.checkpoints=cap;o.every=2048;o.park_mib=0;o.park_slots=0;o.retain_turn=enabled;return o;}()){}
    int64_t ask(const Ids& ids,int64_t hint,bool reply,int64_t batch){
        const int64_t n=ids.size(),from=cache.resume(ids);
        require(e.pos==from&&e.state==state_at(ids,from),"restored state mismatch");
        cache.turn_at(hint<n?hint:-1);
        for(int64_t i=from;i<n;){
            const bool last=i==n-1;
            const int64_t m=last?1:batch==0?cache.until_checkpoint(i,std::min<int64_t>(n-1-i,512)):std::min<int64_t>(n-1-i,batch);
            cache.before(i,last);
            if(!last&&batch>0){
                std::vector<std::pair<int64_t,uint8_t*>> due;
                cache.inside(i,m,due);int64_t done=0;
                for(const auto& d:due){e.eval(ids.data()+i+done,d.first-done);done=d.first;if(d.second)e.save_state(d.second);}
                e.eval(ids.data()+i+done,m-done);
            }else e.eval(ids.data()+i,m);
            cache.read(ids.data()+i,m);i+=m;
        }
        cache.prompt_was(n);
        require(e.pos==n&&e.state==state_at(ids,n)&&cache.seq()==ids,"final prompt state mismatch");
        if(reply){int32_t answer=248000;e.eval(&answer,1);cache.read(&answer,1);}
        return from;
    }
    void cold(const Ids& ids,int64_t hint,int64_t segment,int64_t batch){
        int64_t prev=0;while(prev<int64_t(ids.size())){
            const int64_t end=std::min<int64_t>(prev+segment,ids.size());
            Ids prefix(ids.begin(),ids.begin()+end);
            require(ask(prefix,hint,end==int64_t(ids.size()),batch)==prev,"live prefix mismatch");prev=end;
        }
    }
};
static std::vector<Ids> fixture(const char* path){
    std::ifstream f(path);require(bool(f),"missing fixture");std::vector<Ids> rows;std::string line;
    while(std::getline(f,line)){
        if(line.empty())continue;Ids row;
        for(size_t i=0;i<line.size();){size_t j=line.find(',',i);row.push_back(std::stoi(line.substr(i,j-i)));if(j==std::string::npos)break;i=j+1;}
        rows.push_back(std::move(row));
    }
    require(rows.size()==3,"invalid fixture");std::vector<Ids> ids;
    for(int i=1;i<=2;++i){ids.push_back(rows[0]);ids.back().insert(ids.back().end(),rows[i].begin(),rows[i].end());}
    return ids;
}
int main(int argc,char** argv){
    try{
        require(argc==4,"usage: probe 32k.txt 64k.txt 128k.txt");
        std::printf("{\"ok\":true,\"model_inference\":false,\"production_modified\":false,\"fixed\":[");
        for(int i=0;i<3;++i){
            const auto ids=fixture(argv[i+1]);const int64_t common=std::mismatch(ids[0].begin(),ids[0].end(),ids[1].begin()).first-ids[0].begin();
            const int64_t target=common/2048*2048;
            Trial baseline(false,2),candidate(true,2);
            baseline.cold(ids[1],-1,8192,8192);candidate.cold(ids[1],target,8192,8192);
            const auto old=baseline.ask(ids[0],-1,true,8192);
            require(old==(i==1?0:target),"default policy changed");
            for(int j=0;j<6;++j)require(candidate.ask(ids[j%2],target,true,8192)==target,"protected periodic checkpoint lost");
            require(candidate.ask(ids[1],target,true,8192)==int64_t(ids[1].size())-1,"latest prompt checkpoint lost");
            // Non-periodic aligned branch also needs to survive later marks.
            Trial aligned(true,2);const int64_t aligned_target=common/16*16;
            aligned.cold(ids[1],aligned_target,8192,8192);
            require(aligned.ask(ids[0],aligned_target,true,8192)==aligned_target,"nonperiodic branch lost");
            std::printf("%s{\"prompt_tokens\":%zu,\"common_prefix\":%lld,\"default_reuse\":%lld,\"protected_reuse\":%lld,\"aligned_branch_reuse\":%lld,\"alternating_restores\":6}",i?",":"",ids[0].size(),(long long)common,(long long)old,(long long)target,(long long)aligned_target);
        }
        std::mt19937 rng(20261211);unsigned cases=0,branches=0;
        for(int i=0;i<192;++i){
            const int64_t n=1024+rng()%31744,common=64+rng()%(n-66),hint=common/16*16;
            Ids a(size_t(n),0),b;for(auto& t:a)t=int32_t(rng()%200000);b=a;b[size_t(common)]=(a[size_t(common)]+1)%200000;
            for(int64_t j=common+1;j<n;++j)b[size_t(j)]=int32_t(rng()%200000);
            for(int64_t batch:{int64_t(0),int64_t(700),int64_t(8192)}){
                Trial t(true,2);t.cold(a,hint,8192,batch);
                require(t.ask(b,hint,true,batch)==hint,"random branch checkpoint lost");
                require(t.ask(a,hint,true,batch)==hint,"random reverse branch checkpoint lost");
                require(t.ask(a,hint,true,batch)==n-1,"random latest checkpoint lost");
                ++cases;branches+=2;
            }
        }
        Trial one(true,1);Ids a(5000,1),b=a;b[4500]=2;
        one.cold(a,4096,8192,8192);require(one.ask(b,4096,true,8192)==0,"capacity one cannot promise two marks");
        std::printf("],\"random_cases\":%u,\"random_branch_restores\":%u,\"capacity_one_fallback\":true}\n",cases,branches);
        return 0;
    }catch(const std::exception& e){std::fprintf(stderr,"FAIL: %s\n",e.what());return 1;}
}
