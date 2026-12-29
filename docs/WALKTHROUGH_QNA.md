# AI Walkthrough QnA (Hinglish) — Tomato AI Platform

Judge/interviewer-style sawalon ke jawab, bolne layak Hinglish me.
Part A = original submission me tha · Part B = Arena se baad me add hua.

---

## Basic samajh

**Q1. Ye project hai kya, ek line me?**
A. Tomato AI Platform ek internal LLM gateway hai — 40 product teams ek hi
OpenAI-compatible API se Groq/Gemini/OpenAI/mock models use karti hain, aur
gateway routing, fallback, budget, cache aur guardrails handle karta hai
taaki har team ko ye sab khud na banana pade.

**Q2. Tumne gateway khud kyun banaya? Direct provider API kyun nahi use ki?**
A. Direct API se har team ko alag se rate-limit, budget control, failover,
PII protection aur tracing banana padta. Gateway se ye sab ek jagah mil
jata hai — policy change ek jagah, naya model add ek jagah. Aur agent/evals
jaise internal tools bhi isi se guzarte hain, toh saara spend ek hi ledger
me dikhta hai.

**Q3. Ek request end-to-end kaise jaati hai?**
A. Pehle team key se auth. Phir PII redact, blocked-topic check, schema
check. Router policy se candidates order karta hai. Limiter Lua script se
budget reserve karta hai. Phir ledger me pending entry likhi jati hai,
cache check hota hai. Cache miss pe executor provider ko call karta hai —
breaker, retry, fallback ke saath. Response pe schema validate, cache
store, budget settle, trace settled. Headers me sab dikhta hai — request
id, provider, model, cost, cache status.

## Routing aur resilience

**Q4. Routing policies kaise decide karti hain kaunsa model pehle try hoga?**
A. Team ki policy hoti hai — cheapest me sabse sasta model pehle, fastest me
Peak-EWMA se TTFT estimate sabse kam wala, best-quality me quality rank
sabse zyada wala. Pehla fail ho toh dusra, teesra — fallback chain.
`X-Tomato-Chaos` header se demo me jaan-bujh ke provider fail karke dikha
sakte hain ki failover kaam karta hai.

**Q5. Circuit breaker kab trip hota hai?**
A. 5 consecutive failures pe, ya 30-second window me 50% failure rate pe
(minimum 10 requests). Trip hone pe cooldown 30s; probe fail ho toh
cooldown double ho jata hai. Hard failure — jaise 401 invalid key — pe
provider hard-disable ho jata hai jab tak ek real probe success na ho.

**Q6. Breaker ko Redis-authoritative kaise banaya? Pehle kya problem thi?**
A. (Part B) Pehle har replica ka apna breaker tha — do replicas ek mare hue
provider ko dono try karte, aur recovery pe dono probe bhej dete. Ab window
counters local rehte hain (wo sirf trip decide karte hain), lekin
open/hard-disable state aur half-open probe Redis me authoritative hain —
SET NX EX lease se cluster me sirf ek probe jata hai, aur trip 0.5 second
me saare replicas ko dikh jata hai. Redis na ho toh purana local behaviour.

**Q7. Chaos testing tumhare system me kya hota hai?**
A. `X-Tomato-Chaos: groq` header bhej do toh gateway us provider ko usi
request ke liye fail mark karta hai — bina breaker trip kiye, bina cache
populate kiye. Demo me isse bina asal outage ke failover dikha sakte hain,
aur attempts me chaos alag se recorded rehta hai.

## Budget aur ledger

**Q8. Budget overshoot kaise rukta hai jab 50 requests parallel aayein?**
A. Admission pe Lua script atomic reserve karta hai — sabse mehenge
candidate ke hisaab se estimate lock hota hai, aur parallel requests ek
dusre ka reservation dekhte hain, toh budget cross nahi hota. Call ke baad
settle actuals likhta hai; reservation apne aap expire bhi ho jata hai.

**Q9. Ledger-before-call kya hai? Seedha settle kyun nahi karte?**
A. (Part B) Problem ye thi — call ho gayi, paisa gaya, lekin process crash
ho gaya settle se pehle, toh spend record hi nahi hota. Ab call se pehle
hi pending ledger entry likhi jati hai reserved estimate ke saath, Streams
pe awaited XADD se durable. Baad me wahi entry actuals ke saath settled ho
jati hai. Crash ho toh boot pe orphan sweep pending ko reserved estimate
pe settle kar deta hai — paisa gaya mana jayega, free spend nahi milega.

**Q10. Redis flush ho jaye toh budgets reset ho jayenge kya?**
A. (Part B) Nahi. Redis sirf fast counter hai, asal record Postgres ledger
hai. Boot pe aur `/admin/ledger/rebuild` pe counters ledger se re-seed hote
hain — settled actuals plus pending reservations. Aur seed sirf tab likhta
hai jab counter khali ho; live counters kabhi overwrite nahi hote.

## Cache

**Q11. Semantic cache kaise kaam karta hai? Galat answer serve hone ka risk?**
A. Do level hain — exact hash hit, aur embedding cosine similarity. Lekin
sirf similarity pe bharosa nahi: entity guard hai. Prompt se numbers aur
IDs nikalte hain — order 101 aur order 102 alag entities hain, isliye cache
unhe match hi nahi karega chahe wording same ho. Hamne calibrate karke
measure kiya: similarity-only 8 galat hits deta tha, entity-guarded zero.
Isi liye ₹500 wala cached answer ₹5,000 wale sawal ko kabhi serve nahi
hoga.

**Q12. Cache me kya-kya store nahi hota?**
A. Tools wali requests, temperature > 0, PII wali requests, chaos requests
aur truncated responses — sab bypass. Cache me raw text store hi nahi hota,
sirf hash, fingerprint, vector aur response. Privacy by design.

**Q13. Restart pe cache khatam ho jata tha, ab kaise survive karta hai?**
A. (Part B) Entries ab Postgres `cache_entries` table me pgvector
`vector(384)` + HNSW index me write-through hoti hain. Startup pe memory
index wahan se hydrate ho jata hai. Lookup hot path memory me hi rehta hai
taaki latency na badhe. PG pe vector extension na ho toh JSONB fallback
hai, aur persistence band karna ho toh `TOMATO_CACHE_PERSIST=off` flag hai.

**Q14. Burst guard kya hai? Zyada load pe cache kaise protect karta hai?**
A. (Part B) Load test me dekha ki 50 concurrent requests pe embedder ek
serial queue ban jata hai — p95 464ms gir gaya. Fix: ek time pe max 2
embeds; baki requests semantic lookup skip karke seedha provider pe jati
hain. Queue me fasna mehenga hai, ek miss sasta hai. Exact hits phir bhi
serve hote hain, aur `embed_skipped` metric me dikhta hai.

## Guardrails aur security

**Q15. PII protection kaise kaam karta hai? Provider ko asli number kyun nahi jaata?**
A. Request andar aate hi phone, Aadhaar, PAN, card, UPI, email jaise patterns
`[[PHONE_1]]` placeholders se replace ho jate hain. Provider sirf
placeholders dekhta hai, logs me bhi wahi jata hai. Response wapas aate hi
placeholders asli values se restore — client ko sahi answer milta hai,
beech ke kisi system ko asli PII dikhta hi nahi. Mapping request ke bahar
kabhi nahi jati.

**Q16. Spoken PII — "nau aath saat…" — ye bhi pakadte ho?**
A. (Part B) Haan. Hindi, Hinglish, English aur Devanagari spoken digits —
"double seven" jaisi notations bhi. Sirf poora valid 10-digit sequence hi
phone mana jata hai, isliye counting bolna safe hai, false positive nahi
aayega. Spoken email bhi cover hai — "rahul dot kumar at gmail dot com".

**Q17. API keys database me kaise store hote hain?**
A. Plaintext kabhi nahi — sirf SHA-256 hash aur display prefix. Admin token
aur judge token env se aate hain. Judge token read-only hai: dashboard dekh
sakta hai, kuch change nahi kar sakta — mutations pe 403. Isiliye public
demo safe hai.

## Refund agent

**Q18. Refund agent kaise kaam karta hai? LLM khud refund kyun nahi de sakta?**
A. Agent LLM se sirf gateway ke through baat karta hai. Model tool call
karta hai — lookup_order, issue_refund, escalate_to_human — lekin execute
LLM nahi karta, deterministic policy karta hai: ₹5,000 se upar refund
agent kabhi nahi de sakta, chahe model kitna bhi insist kare. Isliye
TMT-1001 refund hota hai, TMT-1002 (₹10,000) escalate hota hai, TMT-1003
ineligible reject. Har turn trace se linked hota hai.

**Q19. Gemini thought_signature wala bug kya tha? Production me pakda tha.**
A. (Part B) Gemini 3 tool calls ke saath ek signature deta hai jo next
request me wapas bhejna padta hai, warna hard 400. Hamari cheapest policy
me pehla turn Groq de sakta hai (unsigned), dusra turn Gemini pe failover
ho toh history me signature missing → 400. Fix: Gemini-bound requests pe
unsigned tool calls ko Google ka documented placeholder
`skip_thought_signature_validator` bharte hain; real signatures kabhi touch
nahi karte. Ye live demo me pakda gaya, ab wire-level regression test hai.

## Platform aur ops

**Q20. Tracing durable kaise hai? Worker crash ho toh traces lost?**
A. Traces Redis Stream pe consumer group se jate hain; ack tabhi hota hai
jab Postgres write succeed ho. Worker crash ho toh entries redeliver hoti
hain, aur `request_id` primary key hai toh idempotent — duplicate write
safe hai. Bina Redis ke in-process queue same contract deta hai.

**Q21. Prompt registry kyun banayi? Bina deploy prompt change kaise hota hai?**
A. Prompt versions immutable hain; ek `production` label current version
pe point karta hai. Promote matlab label flip — koi deploy nahi, koi restart
nahi. Purana version rollback ke liye hamesha hai, aur har trace me
`prompt_id@version` record hota hai toh pata chalta hai kis version ne
answer diya.

**Q22. Evals kaise chalti hain? Cost-per-correct kya hai?**
A. Dataset ke cases real gateway se guzarte hain — accuracy, latency, cost
per prompt×model. Cost-per-correct (Part B) = total spend ÷ sahi answers.
Ye "is prompt ke liye kaunsa model asli me sasta hai" ka honest number
hai, sirf per-token price se nahi.

**Q23. Judge/demo mode kya hai? Public demo safe kaise hai?**
A. (Part B) `JUDGE_TOKEN` wala read-only token dashboard aur read-only APIs
dekh sakta hai, lekin koi bhi mutation — team banana, prompt promote, key
rotate — 403 deta hai. Judges poora system explore kar sakte hain bina kuch
bigaade. Ek command se demo seed bhi hota hai: `seed_demo.py` team, chats,
agent trace aur eval run daal deta hai.

**Q24. Redis down ho jaye toh system band ho jayega?**
A. Nahi — har jagah graceful degradation hai. Limiter fail-open hai:
admission error pe request jaane deta hai. Breaker local mode pe gir jata
hai. Cache bina PG ke memory-only chal jata hai. PG down ho toh stores
memory fallback. Principle: gateway band nahi hona chahiye, bas thoda kam
smart hoga.

**Q25. Sabse mushkil bug kaunsa tha?**
A. (Part B) Teen candidates hain. Ek: CI me bare pytest `tomato` module
import hi nahi kar pa raha tha — locally `python -m pytest` se mask ho raha
tha. Dusra: Redis Streams consumer shutdown pe hang — blocked XREADGROUP
cancel hone pe atak jata tha. Teesra: Gemini thought_signature wala prod
bug. Common lesson: jo locally "chal raha hai" wo production topology me
alag hota hai — isiliye ab CI real Postgres ke saath chalti hai aur
wire-level tests hain.

**Q26. Limitations kya hain? Agla step kya hoga?**
A. Honest list: kuch window metrics abhi memory aggregate hote hain;
prices list-price estimates hain; production FastEmbed load numbers dobara
run karne hain. Agla scale step: metrics poori tarah PG aggregation pe,
embedder API/dedicated service pe, aur single image ki jagah gateway/worker
split — split points pehle se isolated rakhe hain.

**Q27. Tests aur CI ka status?**
A. (Part B) 129 tests, sab pass — submission pe 84 the. CI Python 3.12 pe
har push pe chalti hai, aur khaas baat: real pgvector Postgres service ke
saath, toh Postgres wale tests skip nahi hote, asal SQL exercise hota hai.
Locally bhi Postgres 16 + pgvector pe poora suite verify kiya hai.
