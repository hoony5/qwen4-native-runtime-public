// Included by the isolated upstream Conversations test translation unit.
// Reuse its actual deterministic recurrent-state and row oracle.
static void rejected_read_is_atomic(Chat& c,const std::vector<int32_t>& ids,int64_t budget) {
    const auto seq=c.kept.seq();
    const auto a=c.e.a,b=c.e.b;
    const auto pos=c.e.at,read=c.e.read;
    const auto state=c.e.h;
    const auto parked=c.kept.parked(),bytes=c.kept.parked_bytes(),evictions=c.kept.evictions(),pins=c.kept.pinned_count();
    check(!c.kept.resume_bounded(ids,budget).has_value(),"read budget rejects before restore");
    check(c.kept.seq()==seq&&c.e.at==pos&&c.e.read==read&&c.e.h==state&&c.e.a==a&&c.e.b==b,
          "rejected read preserves exact live state and rows");
    check(c.kept.parked()==parked&&c.kept.parked_bytes()==bytes&&c.kept.evictions()==evictions&&c.kept.pinned_count()==pins,
          "rejected read preserves cache accounting");
}
static void accepted_read_restores_exactly(Chat& c,const std::vector<int32_t>& ids,int64_t at) {
    const int64_t budget=(int64_t)ids.size()-at;
    const auto result=c.kept.resume_bounded(ids,budget);
    const std::vector<int32_t> expected(ids.begin(),ids.begin()+at);
    check(result.has_value()&&*result==at&&c.kept.seq()==expected&&c.e.holds(expected),
          "exact read budget selects correct state");
}
static void read_budget_cases(){
    const int before=checks;
    const int64_t previous_far=far;
    const auto previous_quits=quits;
    quits=0;far=8192;
    {
        Chat c(options(0));auto a=text(1,4096);
        rejected_read_is_atomic(c,a,-1);
        rejected_read_is_atomic(c,a,4095);
        accepted_read_restores_exactly(c,a,0);
        c.ask(a,0);
        auto b=a+text(2,8192);
        rejected_read_is_atomic(c,b,8191);
        accepted_read_restores_exactly(c,b,4096);
        c.ask(b,0);
        rejected_read_is_atomic(c,b,0);
        accepted_read_restores_exactly(c,b,(int64_t)b.size()-1);
    }
    {
        // Same geometry as the observed 64K cache-miss counterexample.
        auto a=text(7,51215),b=a;b[51192]=(b[51192]+1)%50000;
        for(bool protect:{false,true}){
            CacheOptions o=options(0);o.checkpoints=2;o.retain_turn=protect;
            Chat c(o);
            for(int64_t end=8192;end<51215;end+=8192){
                std::vector<int32_t> prefix(a.begin(),a.begin()+end);
                c.ask(prefix,0);
            }
            c.ask(a,0,protect?49152:-1);
            const auto target=protect?49152:0;
            rejected_read_is_atomic(c,b,(int64_t)b.size()-target-1);
            accepted_read_restores_exactly(c,b,target);
        }
    }
    {
        Chat c(options(64));auto a=text(11,9000),b=text(12,3000);
        c.ask(a,0);c.ask(b,0);
        check(c.kept.parked()==1,"parked read fixture");
        const auto q=a+text(13,50);
        rejected_read_is_atomic(c,q,50);
        accepted_read_restores_exactly(c,q,8999);
    }
    {
        Chat c(options(64));auto a=text(21,3000),b=text(22,4000);
        c.ask(a,0);
        check(c.kept.pin_current("budget-pin",true)==Restored::ok,"pinned read fixture");
        c.ask(b,0);
        const auto q=a+text(23,50);
        rejected_read_is_atomic(c,q,49);
        accepted_read_restores_exactly(c,q,3000);
    }
    {
        // Branch retention and parked-cache pressure must compose. Ten
        // unrelated histories exceed eight parked slots, but the active
        // branch mark remains useful when a retained history returns.
        CacheOptions o=options(64,8);o.checkpoints=2;o.retain_turn=true;
        Chat c(o);std::vector<std::vector<int32_t>> histories;
        const int64_t n=10245,hint=8192,common=10235;
        for(int i=0;i<10;++i){
            histories.push_back(text(1000+i,(int)n));
            // Ensure distinct first tokens, independently of RNG collisions.
            histories.back()[0]=50000+i;
            c.ask(histories.back(),0,hint);
            check(c.kept.parked()<=8,"pressure respects parked slot limit");
        }
        check(c.kept.parked()==8&&c.kept.evictions()>0,"pressure evicts old history");
        auto evicted=histories[0];evicted[(size_t)common]^=1;
        rejected_read_is_atomic(c,evicted,n-hint);
        auto retained=histories[8];retained[(size_t)common]^=1;
        rejected_read_is_atomic(c,retained,n-hint-1);
        accepted_read_restores_exactly(c,retained,hint);
        c.ask(retained,0,hint);
        check(c.kept.parked()<=8,"branch restore respects parked slot limit");
        auto last=histories[9];last[(size_t)common]^=1;
        accepted_read_restores_exactly(c,last,hint);
        c.ask(last,0,hint);
        check(c.kept.parked()<=8,"return branch respects parked slot limit");
    }
    std::mt19937 rng(20261211);
    for(int i=0;i<128;++i){
        const int64_t n=1024+rng()%8192,common=64+rng()%(n-66),hint=common/16*16;
        auto a=text(i+100,(int)n),b=a;b[(size_t)common]=(b[(size_t)common]+1)%50000;
        CacheOptions o=options(0);o.checkpoints=2;o.retain_turn=true;
        Chat c(o);far=i%3==0?0:i%3==1?700:8192;
        c.ask(a,0,hint);
        rejected_read_is_atomic(c,b,n-hint-1);
        accepted_read_restores_exactly(c,b,hint);
        c.ask(b,0,hint);
        rejected_read_is_atomic(c,a,n-hint-1);
        accepted_read_restores_exactly(c,a,hint);
    }
    far=previous_far;quits=previous_quits;
    std::printf("read_budget_cases: %d checks passed; 128 randomized cases, live/parked/pinned, exact boundaries, eight-slot branch pressure\n",checks-before);
}
