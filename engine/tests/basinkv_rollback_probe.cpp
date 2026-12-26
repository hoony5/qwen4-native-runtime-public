// Isolated synthetic CUDA rollback diagnostic. No model or production changes.
// Compare identical logical KV with fresh, live-prefix and historical branches.
#include "basinkv.hpp"
#include <cuda_runtime.h>
#include <cuda_fp16.h>
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>
using namespace strata::poly;
constexpr int H=2,D=128,B=16,N=25552,W=128,S=H*D;
void ck(cudaError_t e){if(e!=cudaSuccess)throw std::runtime_error(cudaGetErrorString(e));}
void require(bool v,const char* msg){if(!v)throw std::runtime_error(msg);}
template<class T> struct Device{
    T* p=nullptr;explicit Device(size_t n){ck(cudaMalloc(reinterpret_cast<void**>(&p),n*sizeof(T)));}
    ~Device(){cudaFree(p);} Device(const Device&)=delete;Device& operator=(const Device&)=delete;
    void upload(const std::vector<T>& x){ck(cudaMemcpy(p,x.data(),x.size()*sizeof(T),cudaMemcpyHostToDevice));}
};
struct Snapshot{
    std::vector<uint16_t> k,v,hot_k,hot_v;
    std::vector<int32_t> g2c,c2g;
};
Snapshot snapshot(BasinKvPool& pool,int n){
    require(pool.seq_len(0)==n,"wrong sequence length");
    Snapshot x;
    x.k.resize(size_t(n)*S);x.v.resize(x.k.size());
    x.hot_k.resize(size_t(W)*B*S);x.hot_v.resize(x.hot_k.size());
    pool.export_rows_f16(0,0,n,x.k.data(),x.v.data());
    pool.read_page_tables(0,x.g2c,x.c2g);
    ck(cudaDeviceSynchronize());
    ck(cudaMemcpy(x.hot_k.data(),pool.hot_k(0),x.hot_k.size()*2,cudaMemcpyDeviceToHost));
    ck(cudaMemcpy(x.hot_v.data(),pool.hot_v(0),x.hot_v.size()*2,cudaMemcpyDeviceToHost));
    const int m=pool.config().max_blocks(),blocks=(n+B-1)/B;
    require(x.g2c.size()==H*W&&x.c2g.size()==size_t(H)*m,"table geometry");
    for(int h=0;h<H;++h){
        for(int s=0;s<W;++s){
            int b=x.g2c[h*W+s];require(b>=0&&b<blocks&&x.c2g[h*m+b]==s,"g2c not bijective");
        }
        for(int b=0;b<m;++b){
            int s=x.c2g[h*m+b];require(s==-1||(b<blocks&&s>=0&&s<W&&x.g2c[h*W+s]==b),"c2g not bijective");
        }
    }
    return x;
}
size_t diff(const std::vector<uint16_t>& a,const std::vector<uint16_t>& b){
    require(a.size()==b.size(),"length");size_t n=0;
    for(size_t i=0;i<a.size();++i)n+=a[i]!=b[i];return n;
}
float f16(uint16_t u){__half x;std::memcpy(&x,&u,2);return __half2float(x);}
struct Comparison{size_t logical_k,logical_v,map_diff,shared_hot_k,shared_hot_v;double attention_max;};
std::vector<double> attend_host(const Snapshot& x,int n){
    // Independent dense softmax over the *actual resident* GPU rows, not the model.
    std::vector<double> out(H*D);const int open=(n-1)%B+1;
    for(int h=0;h<H;++h){
        std::vector<double> scores;std::vector<size_t> offsets;
        for(int s=0;s<W;++s)for(int t=0;t<(s==W-1?open:B);++t){
            size_t off=(size_t(s*B+t)*H+h)*D;
            double v=0;for(int d=0;d<D;++d)v+=std::sin(0.17*(d+1)*(h+1))*f16(x.hot_k[off+d]);
            scores.push_back(v/std::sqrt(double(D)));offsets.push_back(off);
        }
        const double mx=*std::max_element(scores.begin(),scores.end());double z=0;
        for(size_t i=0;i<scores.size();++i){
            double w=std::exp(scores[i]-mx);z+=w;
            for(int d=0;d<D;++d)out[h*D+d]+=w*f16(x.hot_v[offsets[i]+d]);
        }
        for(int d=0;d<D;++d)out[h*D+d]/=z;
    }
    return out;
}
Comparison compare(const Snapshot& a,const Snapshot& b,int n,int max_blocks){
    Comparison c{diff(a.k,b.k),diff(a.v,b.v),0,0,0,0};
    for(int h=0;h<H;++h)for(int s=0;s<W;++s){
        const int block=a.g2c[h*W+s],other=b.c2g[h*max_blocks+block];
        c.map_diff+=block!=b.g2c[h*W+s];
        if(other<0)continue;
        const int rows=std::min(B,n-block*B);
        for(int t=0;t<rows;++t)for(int d=0;d<D;++d){
            size_t i=(size_t(s*B+t)*H+h)*D+d,j=(size_t(other*B+t)*H+h)*D+d;
            c.shared_hot_k+=a.hot_k[i]!=b.hot_k[j];c.shared_hot_v+=a.hot_v[i]!=b.hot_v[j];
        }
    }
    const auto aa=attend_host(a,n),bb=attend_host(b,n);
    for(size_t i=0;i<aa.size();++i)c.attention_max=std::max(c.attention_max,std::abs(aa[i]-bb[i]));
    return c;
}
void emit(int p,const char* kind,const Comparison& c){
    std::printf("{\"checkpoint\":%d,\"kind\":\"%s\",\"logical_k_diff\":%zu,\"logical_v_diff\":%zu,\"page_slot_diff\":%zu,\"shared_hot_k_diff\":%zu,\"shared_hot_v_diff\":%zu,\"resident_attention_max_abs_diff\":%.12g}\n",p,kind,c.logical_k,c.logical_v,c.map_diff,c.shared_hot_k,c.shared_hot_v,c.attention_max);
    std::fflush(stdout);
}
int main(int argc,char** argv){
    try{
        BasinKvConfig cfg;cfg.n_layers=1;cfg.n_head_q=8;cfg.n_head_kv=H;cfg.head_dim=D;cfg.max_seq_len=32768;
        cfg.transfer_cap=8;cfg.index_mode=BasinIndexMode::kQuestInt8;cfg.host_quant=BasinHostQuant::kInt8;
        require(cfg.resident_tokens()==W*B,"resident geometry");
        std::mt19937 rng(20261211);std::uniform_real_distribution<float> dist(-2.0f,2.0f);
        std::vector<float> k(size_t(N)*S),v(k.size()),ak(k.size()),av(k.size());
        for(size_t i=0;i<k.size();++i){k[i]=dist(rng);v[i]=dist(rng);ak[i]=dist(rng);av[i]=dist(rng);}
        Device<float> dk(k.size()),dv(v.size()),da(ak.size()),db(av.size());
        std::vector<float> queries(size_t(16)*8*D);
        for(auto& q:queries)q=dist(rng);
        Device<float> dq(queries.size());dq.upload(queries);
        dk.upload(k);dv.upload(v);da.upload(ak);db.upload(av);
        BasinKvPool pool;pool.init(cfg);require(pool.is_initialized(),"pool unavailable");
        auto append=[&](int start,int n,bool alt){auto off=size_t(start)*S;pool.append_prefill_chunk_f32(0,(alt?da.p:dk.p)+off,(alt?db.p:dv.p)+off,start,n);ck(cudaDeviceSynchronize());};
        auto reset=[&](){pool.reset_all();ck(cudaDeviceSynchronize());};
        if(argc>1){
            require(std::string(argv[1])=="--aligned"&&argc==7,"expected five aligned plans");
            for(int i=2;i<argc;++i){
                const std::string plan=argv[i];std::vector<int> ends;
                size_t at=0;int previous=0;
                while(at<plan.size()){
                    const size_t comma=plan.find(',',at);
                    const auto field=plan.substr(at,comma-at);
                    require(!field.empty()&&field.find_first_not_of("0123456789")==std::string::npos,"invalid plan cut");
                    const int end=std::stoi(field);
                    require(end>previous&&end<=N&&end-previous<=8192,"invalid plan increment");
                    if(comma!=std::string::npos)require(end%B==0,"unaligned intermediate cut");
                    ends.push_back(end);previous=end;
                    if(comma==std::string::npos)break;
                    at=comma+1;require(at<plan.size(),"trailing delimiter");
                }
                require(ends.size()>1&&previous>W*B,"invalid final length");
                reset();append(0,previous,false);const auto cold=snapshot(pool,previous);
                reset();int begin=0;
                for(int end:ends){append(begin,end-begin,false);begin=end;}
                const auto staged=snapshot(pool,previous);
                emit(previous,"aligned_dynamic_vs_cold",compare(cold,staged,previous,cfg.max_blocks()));
            }
            std::printf("{\"complete\":true,\"cases\":5,\"mode\":\"aligned-partition\",\"uva\":%s,\"context\":32768,\"resident\":2048,\"kv_heads\":2,\"head_dim\":128,\"seed\":20261211}\n",pool.is_using_uva()?"true":"false");
            return 0;
        }
        append(0,N,false);const auto cold=snapshot(pool,N);
        for(int p:{16384,20480,22528,24576,24577}){
            reset();append(0,p,false);const auto prefix=snapshot(pool,p);
            append(p,N-p,false);const auto live=snapshot(pool,N);
            reset();append(0,p,false);append(p,N-p,true);
            pool.truncate_all(p);ck(cudaDeviceSynchronize());const auto rewind=snapshot(pool,p);
            append(p,N-p,false);const auto historical=snapshot(pool,N);
            emit(p,"cold_vs_live",compare(cold,live,N,cfg.max_blocks()));
            emit(p,"prefix_vs_rewind",compare(prefix,rewind,p,cfg.max_blocks()));
            emit(p,"live_vs_historical",compare(live,historical,N,cfg.max_blocks()));
            reset();append(0,p,false);append(p,N-p,true);
            for(int i=0;i<16;++i){
                pool.append_decode_token_f32(0,da.p+size_t(i)*S,db.p+size_t(i)*S,N+i);
                pool.submit_lookahead_f32(0,dq.p+size_t(i)*8*D);
            }
            pool.wait_layer_ready(0);ck(cudaDeviceSynchronize());
            const auto admitted=pool.read_admitted_count(0);
            require(admitted>0,"lookahead did not admit any block");
            pool.truncate_all(p);ck(cudaDeviceSynchronize());const auto rewind_selected=snapshot(pool,p);
            append(p,N-p,false);const auto historical_selected=snapshot(pool,N);
            emit(p,"prefix_vs_rewind_lookahead",compare(prefix,rewind_selected,p,cfg.max_blocks()));
            emit(p,"live_vs_historical_lookahead",compare(live,historical_selected,N,cfg.max_blocks()));
            std::printf("{\"checkpoint\":%d,\"kind\":\"lookahead_admissions\",\"admitted\":%llu}\n",p,static_cast<unsigned long long>(admitted));
        }
        std::printf("{\"complete\":true,\"cases\":25,\"lookahead_cases\":5,\"uva\":%s,\"context\":32768,\"resident\":2048,\"kv_heads\":2,\"head_dim\":128,\"seed\":20261211}\n",pool.is_using_uva()?"true":"false");return 0;
    }catch(const std::exception& e){std::fprintf(stderr,"FAIL: %s\n",e.what());return 1;}
}
