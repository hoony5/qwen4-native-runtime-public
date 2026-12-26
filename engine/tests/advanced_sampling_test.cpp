#include "engine/src/poly/sampler.hpp"
#include <cassert>
#include <chrono>
#include <iostream>
#include <numeric>
#include <string>
using namespace strata::poly;

// The actual engine helper's documented first-maximum contract, supplied
// only for this standalone host executable. No model/decoder is mocked.
int strata::poly::most_likely(const float* logits,int n){
    return static_cast<int>(std::max_element(logits,logits+n)-logits);
}
static double mass(const std::vector<AdvancedCandidate>& c,int id){
    for(const auto& x:c)if(x.id==id)return x.p;return 0;
}
static bool near(double a,double b){return std::abs(a-b)<1e-6;}
static void parsing(){
    AdvancedSampling a;
    assert(!a.active());
    assert(parse_advanced_option(a,"typ_p","0.25")==AdvancedOption::valid&&a.active());
    assert(parse_advanced_option(a,"samplers","penalties;dry;top_k;typ_p;top_p;min_p;xtc;temperature")==AdvancedOption::valid);
    assert(a.order.size()==8);
    assert(parse_advanced_option(a,"samplers","top_p;top_p")==AdvancedOption::invalid);
    assert(parse_advanced_option(a,"typ_p","1.1")==AdvancedOption::invalid);
    assert(parse_advanced_option(a,"dry_base","NaN")==AdvancedOption::invalid);
    assert(parse_advanced_option(a,"dry_penalty_last_n","-1")==AdvancedOption::valid);
    assert(parse_advanced_option(a,"dry_breaker_ids","9,2,9")==AdvancedOption::valid);
    assert((a.dry_breaker_ids==std::vector<int32_t>{2,9}));
    assert(parse_advanced_option(a,"other","1")==AdvancedOption::unknown);
    std::cout<<"PASS parser validation and order\n";
}
static void distributions(){
    AdvancedSampler sampler;std::mt19937_64 rng(123);
    const float logits[]={static_cast<float>(std::log(.5)),static_cast<float>(std::log(.3)),static_cast<float>(std::log(.2))};
    Sampling s;s.temperature=1;s.top_k=0;s.advanced.typ_p=.25;
    auto c=sampler.distribution(logits,3,s,{},rng);
    assert(c.size()==1&&c[0].id==1&&near(c[0].p,1));
    std::cout<<"PASS Typical P selects entropy-nearest token, not highest logit\n";
    s.advanced={};s.advanced.xtc_probability=1;s.advanced.xtc_threshold=.25;
    c=sampler.distribution(logits,3,s,{},rng);
    assert(c.size()==2&&mass(c,0)==0&&near(mass(c,1),.6)&&near(mass(c,2),.4));
    std::cout<<"PASS XTC excludes high-probability prefix but preserves boundary\n";
    s.advanced={};s.advanced.dynatemp_range=.4;s.advanced.dynatemp_exponent=1.5;
    c=sampler.distribution(logits,3,s,{},rng);
    const double h=-.5*std::log(.5)-.3*std::log(.3)-.2*std::log(.2);
    const double t=.6+.8*std::pow(h/std::log(3.),1.5);
    assert(near(mass(c,0)/mass(c,1),std::pow(5./3.,1/t)));
    std::cout<<"PASS dynamic temperature entropy mapping and probability ratio\n";
    s.advanced={};s.temperature=.5;s.top_p=.7;
    const float p[]={static_cast<float>(std::log(.6)),static_cast<float>(std::log(.25)),static_cast<float>(std::log(.15))};
    s.advanced.order={SampleStage::temperature,SampleStage::top_p};
    c=sampler.distribution(p,3,s,{},rng);assert(c.size()==1&&c[0].id==0);
    s.advanced.order={SampleStage::top_p,SampleStage::temperature};
    c=sampler.distribution(p,3,s,{},rng);assert(c.size()==2);
    std::cout<<"PASS custom chain ordering changes candidate set\n";
}
static std::unordered_map<int32_t,size_t> oracle(const std::vector<int32_t>& h,const AdvancedSampling& a){
    std::unordered_map<int32_t,size_t> result;
    const auto n=h.size(),first=history_start(n,a.dry_penalty_last_n);
    auto breaker=[&](int32_t id){return std::find(a.dry_breaker_ids.begin(),a.dry_breaker_ids.end(),id)!=a.dry_breaker_ids.end();};
    for(size_t j=first;j<n;++j){
        if(breaker(h[j]))continue;
        size_t best=0;
        for(size_t l=1;l<=j-first;++l){
            bool ok=true;
            for(size_t k=0;k<l;++k){
                if(breaker(h[n-l+k])||h[n-l+k]!=h[j-l+k]){ok=false;break;}
            }
            if(ok)best=l;
        }
        if(best>=static_cast<size_t>(a.dry_allowed_length))result[h[j]]=std::max(result[h[j]],best);
    }
    return result;
}
static void dry(){
    std::vector<size_t> z;std::unordered_map<int32_t,size_t> got;uint64_t checked=0;
    // Exhaust every ternary history through length 8 against independent
    // explicit substring comparison, not the production Z algorithm.
    size_t total=1;
    for(size_t n=0;n<=8;++n){
        if(n)total*=3;
        for(size_t k=0;k<total;++k){
            size_t q=k;std::vector<int32_t> h(n);
            for(auto& x:h){x=static_cast<int32_t>(q%3);q/=3;}
            for(int window:{-1,0,3,6})for(int allowed:{1,2,3})for(bool use_breaker:{false,true}){
                AdvancedSampling a;a.dry_penalty_last_n=window;a.dry_allowed_length=allowed;
                if(use_breaker)a.dry_breaker_ids={2};
                dry_repetitions(h,a,z,got);assert(got==oracle(h,a));++checked;
            }
        }
    }
    Sampling s;s.temperature=1;s.top_k=0;s.advanced.dry_multiplier=2;s.advanced.dry_base=2;
    const float l[]={0,4,1};std::mt19937_64 rng(44);AdvancedSampler sampler;
    auto c=sampler.distribution(l,3,s,{1,2,1,2},rng);
    assert(near(mass(c,1)/mass(c,2),std::exp(1.)));
    std::vector<int32_t> long_history(131072,1);
    auto start=std::chrono::steady_clock::now();
    dry_repetitions(long_history,s.advanced,z,got);
    assert(got.at(1)==long_history.size()-1);
    auto ms=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-start).count();
    std::cout<<"PASS DRY independent exhaustive histories="<<checked<<"; 131072 repeated tokens ms="<<ms<<"\n";
}
static void old_and_boundary(){
    Sampler sampler;Sampling s;std::mt19937_64 a(7),b(7);const float logits[]={1,3,2};
    assert(Sampler::greedy(s));assert(sampler.pick(logits,3,s,{},a)==1);
    s.advanced.dry_multiplier=10;assert(!Sampler::greedy(s));
    assert(sampler.pick(logits,3,s,{1,2,1,2},a)==2);
    s.advanced={};s.temperature=.8f;s.top_k=3;
    for(int i=0;i<100;++i)assert(sampler.pick(logits,3,s,{},a)==sampler.pick(logits,3,s,{},b));
    s.advanced.typ_p=.9;s.logit_bias={{0,-100},{1,-100},{2,-100}};
    try{sampler.pick(logits,3,s,{},a);assert(false);}catch(const std::runtime_error&){}
    std::cout<<"PASS legacy greedy/seed determinism and all-banned boundary\n";
}
int main(){parsing();distributions();dry();old_and_boundary();std::cout<<"ADVANCED SAMPLER HOST PASS\n";}

