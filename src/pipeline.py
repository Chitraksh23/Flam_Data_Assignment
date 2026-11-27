#!/usr/bin/env python3
"""Streaming, deterministic corpus curation. No network access is used here."""
from __future__ import annotations
import csv, hashlib, html, json, math, os, re, shutil, sys, unicodedata
from collections import Counter, defaultdict
from pathlib import Path
from typing import Iterator

DEV = re.compile(r"[\u0900-\u097f]")
LATIN = re.compile(r"[A-Za-z]")
HI_WORDS = set("hai hain ho hun tha thi the nahi nahin kya ka ki ke ko se me mein main hum tum aap ye yeh woh voh aur par bhi to toh kyu kyun kyunki lekin raha rahi rahe kar karo karna hua hui wale wali waala ji achha acha accha bhai yaar mujhe tumhe usko iska iski apna apni mera meri tera teri ek do bahut bohot ab kal aaj ghar pyar dil desh kaise bas mat chahiye sahi kahan jab tak mere tere unke sab log beta beti namaste shukriya dhanyavaad".split())
EN_WORDS = set("the a an is are was were be been being to of in on at for with and or but not this that these those it i you he she they we from as by have has had do does did can will would should could about into than then if so what when where why how which who your our their its".split())
WS = re.compile(r"\s+")
TOKEN = re.compile(r"[a-z0-9]+|[\u0900-\u097f]+", re.I)
PHONE = re.compile(r"(?<!\d)(?:\+?91[\s().-]*)?[6-9](?:[\s().-]*\d){9}(?!\d)")
AADHAAR = re.compile(r"(?<!\d)\d{4}[ -]?\d{4}[ -]?\d{4}(?!\d)")
PAN = re.compile(r"(?i)(?<![A-Z0-9])[A-Z]{5}\d{4}[A-Z](?![A-Z0-9])")
EMAIL = re.compile(r"(?i)(?<![\w.+-])[\w.+-]+@[\w.-]+\.[A-Z]{2,}(?!\w)")
URL = re.compile(r"(?i)https?://\S+")

def norm(s: str) -> str:
    s = unicodedata.normalize("NFC", s)
    s = "".join(ch for ch in s if unicodedata.category(ch) not in {"Cf", "Cc", "Cs"} or ch in "\n\t")
    # Retain table/list contents while removing HTML tag syntax and attributes.
    s = re.sub(r"<\s*/?\s*[A-Za-z][^<>]{0,300}>", " ", s)
    s = html.unescape(s).replace("\u00a0", " ")
    return WS.sub(" ", s).strip()

def language(s: str) -> str:
    letters = [c for c in s if c.isalpha()]
    if not letters: return "other"
    dev = sum("\u0900" <= c <= "\u097f" for c in letters)
    if dev / len(letters) >= .20: return "hi"
    words = [w.lower() for w in re.findall(r"[A-Za-z]+", s)]
    hw = sum(w in HI_WORDS for w in words)
    ew = sum(w in EN_WORDS for w in words)
    if len(words) and hw >= 2 and (hw / len(words) >= .12 or hw >= 4): return "hi-Latn"
    if len(words) >= 4 and ew >= 2 and ew / len(words) >= .12: return "en"
    return "other"

def redact(s: str) -> str:
    s = PAN.sub("<PAN>", s)
    s = AADHAAR.sub("<AADHAAR>", s)
    s = EMAIL.sub("<EMAIL>", s)
    return PHONE.sub("<PHONE>", s)

def quality_reason(s: str) -> str | None:
    if not s: return "empty"
    if "\ufffd" in s or s.count("\ufffd") >= 2: return "garbled_replacement_char"
    visible = sum(not unicodedata.category(c).startswith("C") for c in s)
    if visible and sum(unicodedata.category(c) == "Co" for c in s) / visible > .03: return "private_use_glyphs"
    urls=URL.findall(s); plain=URL.sub(" ",s).strip()
    url_chars=sum(map(len,urls))
    if (len(urls)>=3 and url_chars/max(1,len(s))>.35) or (urls and not plain): return "url_spam"
    tags = re.findall(r"<[^>]{1,100}>", s)
    if len(tags) >= 3 and sum(map(len, tags)) / max(1, len(s)) > .20: return "markup_heavy"
    words = [w.lower() for w in s.split()]
    if len(words) >= 16:
        counts=Counter(words); top=max(counts.values())/len(words)
        run=longest=1
        for left,right in zip(words,words[1:]):
            run=run+1 if left==right else 1; longest=max(longest,run)
        if top>=.55 and longest>=6: return "repetitive_spam"
    if len(s) < 3: return "too_short"
    return None

def source_name(path: Path) -> str:
    p = str(path).lower()
    if "wikipedia" in p: return "Hindi Wikipedia 20231101"
    if "phinc" in p: return "PHINC"
    return path.parent.name or "unknown"

def records(path: Path) -> Iterator[dict]:
    suffix = path.suffix.lower()
    if suffix in {".parquet", ".pq"}:
        import pyarrow.parquet as pq
        pf = pq.ParquetFile(path)
        for batch in pf.iter_batches(batch_size=512):
            for row in batch.to_pylist(): yield row
    elif suffix in {".jsonl", ".ndjson"}:
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict): yield obj
                except (json.JSONDecodeError, UnicodeDecodeError):
                    yield {"__malformed__": True}
    elif suffix == ".json":
        # JSON arrays are loaded incrementally with the stdlib decoder.
        dec = json.JSONDecoder()
        with path.open("r", encoding="utf-8", errors="replace") as f:
            buf = ""; started = False
            while True:
                chunk = f.read(65536)
                if not chunk: break
                buf += chunk
                if not started:
                    at = buf.find("[")
                    if at < 0: continue
                    buf, started = buf[at+1:], True
                while True:
                    buf = buf.lstrip(" \t\r\n,")
                    if not buf or buf.startswith("]"): break
                    try: obj, end = dec.raw_decode(buf)
                    except json.JSONDecodeError: break
                    if isinstance(obj, dict): yield obj
                    buf = buf[end:]
            if buf.strip(" \t\r\n,]"): yield {"__malformed__": True}
    elif suffix in {".csv", ".tsv"}:
        with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as f:
            reader = csv.DictReader(f, delimiter="\t" if suffix == ".tsv" else ",")
            for row in reader:
                if None in row: yield {"__malformed__": True}; continue
                yield row
    else:
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for i, line in enumerate(f): yield {"id": str(i), "text": line}

def extract(obj: dict) -> tuple[str, str]:
    if "__malformed__" in obj: raise ValueError("malformed_record")
    keys = list(obj)
    # Favor the language-bearing/source text field over translations, titles and metadata.
    preferred = ["text", "sentence", "hinglish", "human-generated hinglish", "content", "body", "document", "article"]
    low = {str(k).strip().lower(): k for k in keys}
    for candidate in preferred:
        if candidate in low and isinstance(obj[low[candidate]], str):
            return str(obj.get("id", obj.get("_id", ""))), obj[low[candidate]]
    choices = [(k, v) for k, v in obj.items() if isinstance(v, str) and len(v.strip()) >= 3]
    if not choices: raise ValueError("missing_text_field")
    k, value = max(choices, key=lambda kv: (len(kv[1]), str(kv[0])))
    return str(obj.get("id", obj.get("_id", ""))), value

def romanize(text: str) -> str:
    """Small deterministic Devanagari approximation for cross-script leak checks."""
    cons = {"क":"k","ख":"kh","ग":"g","घ":"gh","ङ":"ng","च":"ch","छ":"chh","ज":"j","झ":"jh","ञ":"ny","ट":"T","ठ":"Th","ड":"D","ढ":"Dh","ण":"N","त":"t","थ":"th","द":"d","ध":"dh","न":"n","प":"p","फ":"ph","ब":"b","भ":"bh","म":"m","य":"y","र":"r","ल":"l","व":"v","श":"sh","ष":"sh","स":"s","ह":"h","क़":"q","ख़":"kh","ग़":"gh","ज़":"z","ड़":"r","ढ़":"rh","फ़":"f"}
    vowels = {"अ":"a","आ":"aa","इ":"i","ई":"ii","उ":"u","ऊ":"uu","ऋ":"ri","ए":"e","ऐ":"ai","ओ":"o","औ":"au"}
    signs = {"ा":"aa","ि":"i","ी":"ii","ु":"u","ू":"uu","ृ":"ri","े":"e","ै":"ai","ो":"o","ौ":"au"}
    marks = {"ं":"n","ँ":"n","ः":"h","़":"","्":""}
    out=[]; pending=False
    for ch in text:
        if ch in cons:
            if pending: out.append("a")
            out.append(cons[ch]); pending=True
        elif ch in vowels:
            if pending: out.append("a")
            out.append(vowels[ch]); pending=False
        elif ch in signs:
            if pending: out.append(signs[ch]); pending=False
            else: out.append(signs[ch])
        elif ch == "्": pending=False
        elif ch in marks: out.append(marks[ch])
        elif ch in "।॥":
            if pending: out.append("a"); pending=False
            out.append(" ")
        else:
            if pending: out.append("a"); pending=False
            out.append(ch)
    if pending: out.append("a")
    return norm("".join(out)).lower()

def token_set(text: str) -> set[str]: return set(TOKEN.findall(text.lower()))
def shingles(text: str) -> set[str]:
    words = re.findall(r"[a-z0-9]+|[\u0900-\u097f]+", text.lower())
    return {" ".join(words[i:i+3]) for i in range(len(words)-2)}
def fingerprint(text: str, docfreq: Counter, total_docs: int, idf_cache: dict) -> int:
    grams = shingles(text)
    if not grams: return int(hid(text)[:16],16)
    # Bound hashing work for very long pages. A stable lexical sample keeps results reproducible.
    import numpy as np
    selected=sorted(grams)[:512]
    def idf(token):
        if token not in idf_cache: idf_cache[token]=1.0+math.log((total_docs+1)/(docfreq.get(token,0)+1))
        return idf_cache[token]
    values=np.fromiter((int.from_bytes(hashlib.blake2b(g.encode("utf-8"),digest_size=8).digest(),"little") for g in selected),dtype=np.uint64,count=len(selected))
    bit_values=np.unpackbits(values.view(np.uint8).reshape(-1,8),axis=1,bitorder="little").astype(np.float32)
    weights=np.fromiter((sum(idf(t) for t in g.split()) for g in selected),dtype=np.float32,count=len(selected))
    votes=(bit_values*weights[:,None]).sum(axis=0)
    return sum((1<<i) for i,v in enumerate(votes) if 2*float(v)>=float(weights.sum()))
def bands(fp: int): return tuple((fp >> (16*i)) & 0xffff for i in range(4))
def sim(a: str, b: str, docfreq: Counter, total_docs: int) -> float:
    aa, bb = token_set(a), token_set(b)
    weight=lambda w: 1.0 + __import__("math").log((total_docs+1)/(docfreq.get(w,0)+1))
    union=aa|bb
    return sum(weight(w) for w in aa&bb) / max(1.0,sum(weight(w) for w in union))
def hid(text: str) -> str: return hashlib.sha256(text.encode("utf-8")).hexdigest()
def close(a: str,b: str,docfreq: Counter,total_docs: int) -> bool:
    if min(len(a),len(b)) < 45: return False
    # IDF-weighted set Jaccard discounts repeated boilerplate; threshold calibrated on reviewed source pairs.
    return sim(a,b,docfreq,total_docs) >= 0.90

def main(raw_dir: str, out_dir: str):
    raw, dest = Path(raw_dir), Path(out_dir).resolve()
    if not raw.is_dir(): raise SystemExit(f"raw_dir does not exist: {raw}")
    build = dest.with_name(dest.name + ".building")
    backup = dest.with_name(dest.name + ".previous")
    if backup.exists() and not dest.exists(): os.replace(backup,dest)
    if build.exists(): shutil.rmtree(build)
    build.mkdir(parents=True)
    temp = build / "spool.jsonl"
    inputs = sorted(p for p in raw.rglob("*") if p.is_file() and p.name != "sources.json")
    sources=[]; source_info={}
    meta_path=raw/"sources.json"
    if meta_path.exists():
        try: source_info={x["file"].replace("\\","/"):x for x in json.loads(meta_path.read_text(encoding="utf-8"))}
        except Exception: source_info={}
    hashes={}
    for p in inputs:
        h=hashlib.sha256()
        with p.open("rb") as f:
            for block in iter(lambda:f.read(1024*1024),b""): h.update(block)
        hashes[str(p.relative_to(raw)).replace("\\","/")]=h.hexdigest()
    malformed=Counter(); totals=Counter(); eval_best={"hi":[],"hi-Latn":[]}
    import heapq
    # Stable min-hash reservoirs allow the held-out set to be chosen in one streaming pass.
    with temp.open("w",encoding="utf-8",newline="\n") as spool:
        for path in inputs:
            src=source_name(path); source_info_for=source_info.get(str(path.relative_to(raw)).replace("\\","/"),{})
            filedocs=0
            for idx,obj in enumerate(records(path)):
                totals[src]+=1; filedocs+=1
                doc_id, rawtext = "", ""
                try:
                    doc_id, rawtext=extract(obj)
                    text=norm(rawtext)
                    if not doc_id: doc_id=f"{src}:{idx}:{hid(text)[:12]}"
                    lang=language(text)
                    q=quality_reason(text)
                except Exception as e:
                    malformed[src]+=1
                    doc_id=f"{src}:{idx}:malformed"; text=""; lang="other"; q="malformed_record"
                candidate={"id":doc_id,"text":text,"lang":lang,"source":src,"stage0_reason":q}
                spool.write(json.dumps(candidate,ensure_ascii=False,separators=(",",":"))+"\n")
                if not q and lang in eval_best:
                    rank=int(hid(src+"\0"+doc_id)[:16],16)
                    arr=eval_best[lang]
                    # Keep the 100 smallest stable hashes per language.
                    if len(arr)<100: heapq.heappush(arr,(-rank,doc_id,text,src))
                    elif rank < -arr[0][0]: heapq.heapreplace(arr,(-rank,doc_id,text,src))
            sources.append({"name":source_info_for.get("name",src),"url":source_info_for.get("url",""),"license":source_info_for.get("license","verify license for new source"),"file":str(path.relative_to(raw)).replace("\\","/"),"documents":filedocs,"bytes":path.stat().st_size,"sha256":hashes[str(path.relative_to(raw)).replace("\\","/")],"download_date":source_info_for.get("download_date","unknown"),"revision":source_info_for.get("revision","unknown")})
    print("First pass complete:", dict(totals), "malformed:", dict(malformed), flush=True)
    eval_docs=[]
    for lang in ("hi","hi-Latn"):
        eval_docs.extend(sorted(((doc_id,text,src) for _,doc_id,text,src in eval_best[lang]),key=lambda x:(x[2],hid(x[0])))[:100])
    eval_ids={x[0] for x in eval_docs}
    if len(eval_docs)<200:
        # Fail loudly instead of claiming an eval count the data cannot support.
        raise SystemExit(f"Only {len(eval_docs)} eligible eval documents; expected 200 (hi={len(eval_best['hi'])}, hi-Latn={len(eval_best['hi-Latn'])}).")
    eval_rows=[]
    for i,(doc_id,text,src) in enumerate(eval_docs):
        eval_rows.append({"eval_id":f"eval-{i+1:04d}","text":redact(text),"lang":language(text),"source":src})
    eval_norm={row["eval_id"]:norm(row["text"]).lower() for row in eval_rows}
    eval_roman={row["eval_id"]:norm(romanize(row["text"])).lower() if row["lang"]=="hi" else eval_norm[row["eval_id"]] for row in eval_rows}
    # Corpus-specific inverse-document-frequency statistics for deliberate near-copy judgments.
    docfreq=Counter(); total_docs=0
    with temp.open("r",encoding="utf-8") as spool:
        for line in spool:
            row=json.loads(line)
            if not row["stage0_reason"] and row["lang"] in {"hi","hi-Latn"}:
                docfreq.update(token_set(row["text"])); total_docs+=1
    ledger_path=build/"ledger.jsonl"; clean_path=build/"clean"; clean_path.mkdir()
    contamination={}; seen_exact={}; seen_text={}; near_index=defaultdict(list); counts=Counter(); out_count=0
    eval_exact=defaultdict(list); eval_index=defaultdict(list); eval_cross_exact=defaultdict(list); idf_cache={}
    for eid,en in eval_norm.items():
        eval_exact[en].append(eid)
        cross=eval_roman[eid]; eval_cross_exact[cross].append(eid)
        for band, value in enumerate(bands(fingerprint(en,docfreq,total_docs,idf_cache))): eval_index[(band,value)].append((eid,en,"same_script"))
        if cross != en:
            for band, value in enumerate(bands(fingerprint(cross,docfreq,total_docs,idf_cache))): eval_index[(band,value)].append((eid,cross,"cross_script_romanized"))
    # Exact/near duplicate state is proportional to the corpus; records themselves stay on disk/output.
    with temp.open("r",encoding="utf-8") as spool, ledger_path.open("w",encoding="utf-8",newline="\n") as led, (clean_path/"part-00000.jsonl").open("w",encoding="utf-8",newline="\n") as clean:
        for line in spool:
            row=json.loads(line); doc_id,text,lang,src=row["id"],row["text"],row["lang"],row["source"]
            counts["input"]=counts.get("input",0)+1
            counts["input_"+lang]+=1
            status,stage,reason,dup="dropped","quality","",None
            q=row["stage0_reason"]
            if doc_id in eval_ids:
                stage,reason="eval_holdout","reserved_for_eval"
            elif q:
                reason=q
            elif lang not in {"hi","hi-Latn"}:
                stage,reason="language","outside_target_languages"
            else:
                text=redact(text)
                canonical=norm(text).lower()
                # Eval contamination: same normalized content, cross-script romanized content, then near-copy.
                leaked=[]
                for eid in eval_exact.get(canonical,[]): leaked.append((eid,"exact_normalized"))
                for eid in eval_cross_exact.get(canonical,[]):
                    if (eid,"cross_script_romanized") not in leaked: leaked.append((eid,"cross_script_romanized"))
                # Use inverted trigram indices to avoid comparing every train row to all eval rows.
                fp=fingerprint(canonical,docfreq,total_docs,idf_cache)
                cand=defaultdict(set)
                # Romanize held-out Devanagari once; compare it with training Latin text.
                for band, value in enumerate(bands(fp)):
                    for eid, ref, how in eval_index.get((band,value),[]): cand[(eid,ref,how)].add(band)
                for (eid,ref,how),_shared in cand.items():
                    if any(leaked_eid==eid and method in {"exact_normalized","cross_script_romanized"} for leaked_eid,method in leaked): continue
                    if close(canonical,ref,docfreq,total_docs):
                        method="near_weighted_jaccard_0.90" if how=="same_script" else "cross_script_romanized_near_weighted_jaccard_0.90"
                        if (eid,method) not in leaked: leaked.append((eid,method))
                if leaked:
                    stage,reason="contamination_removed","eval_leak"
                    for eid,method in leaked: contamination.setdefault(eid,[]).append({"id":doc_id,"method":method})
                elif canonical in seen_exact:
                    stage,reason,dup="deduplicate","exact_duplicate",seen_exact[canonical]
                else:
                    dup_match=None
                    # Finite, exact verification protects against false positives from fingerprints.
                    grams=shingles(canonical); candidate_ids=set()
                    for band, value in enumerate(bands(fp)): candidate_ids.update(near_index.get((band,value),()))
                    for prior_id in sorted(candidate_ids):
                        if close(canonical,seen_text[prior_id],docfreq,total_docs): dup_match=prior_id; break
                    if dup_match:
                        stage,reason,dup="deduplicate","near_duplicate_weighted_jaccard_0.90",dup_match
                    else:
                        status,stage,reason="kept","", ""
                        seen_exact[canonical]=doc_id; seen_text[doc_id]=canonical
                        for band, value in enumerate(bands(fp)): near_index[(band,value)].append(doc_id)
                        out={"id":doc_id,"text":text,"lang":lang,"source":src}
                        clean.write(json.dumps(out,ensure_ascii=False,separators=(",",":"))+"\n")
                        counts["kept_"+lang]+=1; out_count+=1
            counts["dropped_"+stage if status=="dropped" else "kept_total"]+=1
            if status=="dropped": counts["dropped_"+stage+"_"+lang]+=1
            led.write(json.dumps({"id":doc_id,"status":status,"stage":stage,"reason":reason,"dup_of":dup},ensure_ascii=False,separators=(",",":"))+"\n")
            if counts["input"] % 10000 == 0: print(f"Second pass: {counts['input']} / {sum(totals.values())}",flush=True)
    (build/"eval.jsonl").write_text("".join(json.dumps(x,ensure_ascii=False,separators=(",",":"))+"\n" for x in eval_rows),encoding="utf-8")
    with (build/"contamination.jsonl").open("w",encoding="utf-8",newline="\n") as f:
        for row in eval_rows:
            hits=contamination.get(row["eval_id"],[])
            if hits: f.write(json.dumps({"eval_id":row["eval_id"],"train_ids":sorted({h["id"] for h in hits}),"method":sorted(set(h["method"] for h in hits))},ensure_ascii=False,separators=(",",":"))+"\n")
    # Deterministic, bounded-size review sample selected by hash rank.
    sample=[]
    with (clean_path/"part-00000.jsonl").open("r",encoding="utf-8") as f:
        for line in f:
            row=json.loads(line); key=int(hid(row["id"])[:16],16)
            if len(sample)<1000: heapq.heappush(sample,(-key,row["id"],line))
            elif key < -sample[0][0]: heapq.heapreplace(sample,(-key,row["id"],line))
    sample_dir=build/"sample"; sample_dir.mkdir()
    (sample_dir/"cleaned_1000.jsonl").write_text("".join(x[2] for x in sorted(sample,key=lambda x:-x[0])),encoding="utf-8")
    manifest={"pipeline_version":"1.0.0","run_date":"2026-11-27","sources":sources,"input_hashes_sha256":hashes,"thresholds":{"near_duplicate_idf_weighted_token_jaccard":0.90,"near_min_chars":45,"language_dev_fraction":0.20,"heldout_per_language":100},"counts":dict(counts),"malformed_records_by_source":dict(malformed),"output":{"format":"jsonl","kept_documents":out_count,"eval_documents":len(eval_rows),"contaminated_eval_items":len(contamination),"contamination_removed_training_documents":len({h["id"] for values in contamination.values() for h in values})},"eval_purpose":"Measure script-aware Hindi and Hinglish sentence understanding on held-out source examples.","rebuild":"Run ./download.sh, install requirements.txt once, then ./run.sh raw <out_dir>; run.sh uses only local files and is offline."}
    (build/"manifest.json").write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    temp.unlink(missing_ok=True)
    if backup.exists(): shutil.rmtree(backup)
    if dest.exists(): os.replace(dest,backup)
    os.replace(build,dest)
    if backup.exists(): shutil.rmtree(backup)
    print(json.dumps({"documents_in":counts["input"],"kept_hi":counts["kept_hi"],"kept_hi-Latn":counts["kept_hi-Latn"],"eval":len(eval_rows),"contaminated_eval_items":len(contamination),"output":str(dest)},ensure_ascii=False,indent=2))

if __name__=="__main__":
    if len(sys.argv)!=3: raise SystemExit("usage: python pipeline.py <raw_dir> <out_dir>")
    main(sys.argv[1],sys.argv[2])
