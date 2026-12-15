"""agent-api: FastAPI + LangChain create_agent, checkpoint Postgres, duyệt người, 2 lớp phân quyền."""
from __future__ import annotations

import contextlib
import re
import time
import uuid
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from langchain.agents import create_agent
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
import openai
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.types import Command
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from day28_common import auth
from day28_common.logs import setup
from day28_common.mcp_client import MCPToolError

from . import config, gateway, tools
from .prompt import SYNTHESIZE, SYSTEM_PROMPT

log = setup("agent-api")

CHATS = Counter("day28_agent_chats_total", "Lượt chat theo kết quả", ["outcome"])
CHAT_SECONDS = Histogram("day28_agent_chat_seconds", "Thời gian xử lý một lượt chat",
                         buckets=(0.5, 1, 2, 3, 5, 8, 12, 20, 30, 45, 60, 90, 120))
LOGINS = Counter("day28_agent_logins_total", "Đăng nhập", ["outcome"])

_state: dict[str, Any] = {}


# ---------------- Langfuse (tùy chọn, không làm hỏng chat nếu lỗi) ----------------

def _langfuse():
    if "lf" in _state:
        return _state["lf"]
    lf = None
    if config.LANGFUSE_PUBLIC_KEY and config.LANGFUSE_SECRET_KEY:
        try:
            from langfuse import Langfuse
            lf = Langfuse(public_key=config.LANGFUSE_PUBLIC_KEY, secret_key=config.LANGFUSE_SECRET_KEY,
                          host=config.LANGFUSE_HOST)
        except Exception as exc:  # noqa: BLE001
            log.warning("langfuse tắt: %s", exc)
    _state["lf"] = lf
    return lf


@contextlib.contextmanager
def trace_turn(name: str, session_id: str, user_id: str, input_: dict):
    """Một trace `agent-chat` mỗi lượt; span con cho LLM và từng tool qua CallbackHandler."""
    lf = _langfuse()
    if lf is None:
        yield None, []
        return
    from langfuse import propagate_attributes
    from langfuse.langchain import CallbackHandler
    safe_session = re.sub(r"[^\x20-\x7e]", "_", session_id)[:200]
    with lf.start_as_current_observation(name=name, as_type="agent", input=input_) as span:
        with propagate_attributes(session_id=safe_session, user_id=user_id, trace_name="agent-chat",
                                  tags=["day28", name]):
            yield span, [CallbackHandler()]


# ---------------- lifecycle ----------------

@contextlib.asynccontextmanager
async def lifespan(_: FastAPI):
    conninfo = (f"host={config.AGENT_DB['host']} dbname={config.AGENT_DB['dbname']} "
                f"user={config.AGENT_DB['user']} password={config.AGENT_DB['password']}")
    pool = AsyncConnectionPool(conninfo, min_size=1, max_size=8, open=False,
                               kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row})
    await pool.open(wait=True, timeout=60)
    saver = AsyncPostgresSaver(pool)
    await saver.setup()
    _state["checkpointer"] = saver
    _state["model"] = ChatOpenAI(model="llm", base_url=f"{config.LITELLM_URL}/v1", api_key=config.LITELLM_KEY,
                                 temperature=0, max_tokens=config.LLM_MAX_TOKENS, timeout=120, max_retries=6)
    log.info("agent-api sẵn sàng (MCP qua %s)", config.MCP_VIA)
    yield
    lf = _state.get("lf")
    if lf is not None:
        lf.shutdown()
    await pool.close()


app = FastAPI(title="day28 agent-api", lifespan=lifespan)


# ---------------- auth ----------------

def current_claims(request: Request) -> dict:
    token = auth.bearer(request.headers.get("authorization"))
    try:
        claims = auth.verify(token)
    except auth.AuthError as exc:
        raise HTTPException(401, str(exc), headers={"WWW-Authenticate": "Bearer"}) from exc
    except auth.Forbidden as exc:
        raise HTTPException(403, str(exc)) from exc
    if claims["role"] == "research":
        raise HTTPException(403, "vai trò research chỉ dành cho research-agent")
    claims["_token"] = token
    return claims


class LoginBody(BaseModel):
    username: str
    password: str


class ChatBody(BaseModel):
    message: str = Field(min_length=1, max_length=8000)
    thread_id: str | None = Field(default=None, max_length=120)


class ResumeBody(BaseModel):
    thread_id: str = Field(min_length=1, max_length=120)
    approve: bool


class ToolBody(BaseModel):
    tool: str
    args: dict = Field(default_factory=dict)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/auth/login")
async def login(body: LoginBody) -> dict:
    user = config.USERS.get(body.username)
    if user is None or not user[0] or not auth.same_secret(body.password, user[0]):
        LOGINS.labels("failed").inc()
        raise HTTPException(401, "sai tên đăng nhập hoặc mật khẩu")
    LOGINS.labels("ok").inc()
    return {"access_token": auth.issue(body.username, user[1], ttl=config.TOKEN_TTL), "token_type": "bearer",
            "role": user[1]}


# ---------------- agent ----------------

def _text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") if isinstance(p, dict) else str(p) for p in content)
    return str(content or "")


def _thread_key(claims: dict, thread_id: str) -> str:
    return f"{claims['sub']}:{thread_id}"


async def _prior_write(cfg: dict) -> bool:
    """Luồng này đã từng có lời gọi create_credit_request chưa (để hiểu 'gửi lại yêu cầu đó')."""
    probe = create_agent(_state["model"], [], checkpointer=_state["checkpointer"])
    snap = await probe.aget_state(cfg)
    for m in (snap.values or {}).get("messages", []):
        if any(tc.get("name") == "create_credit_request" for tc in (getattr(m, "tool_calls", None) or [])):
            return True
    return False


def _model_for(span) -> ChatOpenAI:
    """Mô hình cho một lượt: nối trace với LiteLLM bằng W3C `traceparent` + metadata Langfuse, để generation
    LiteLLM ghi nằm TRONG trace `agent-chat` (cùng trace id, cha là span của lượt)."""
    base = _state["model"]
    trace_id, span_id = getattr(span, "trace_id", None), getattr(span, "id", None)
    if not (trace_id and span_id):
        return base
    return base.model_copy(update={
        "default_headers": {"traceparent": f"00-{trace_id}-{span_id}-01"},
        "extra_body": {"metadata": {"existing_trace_id": trace_id, "parent_observation_id": span_id,
                                    "generation_name": "litellm-llm", "tags": ["day28", "via-agent-api"]}},
    })


async def _agent(claims: dict, message: str | None, resuming: bool, cfg: dict | None = None, span=None):
    prior = bool(cfg and message and not resuming and tools.is_resend(message) and await _prior_write(cfg))
    tool_list = await tools.build_tools(claims, claims["_token"], message, resuming, prior_write=prior)
    return create_agent(_model_for(span), tool_list, system_prompt=SYSTEM_PROMPT,
                        checkpointer=_state["checkpointer"])


def _pending(snapshot) -> dict | None:
    for it in getattr(snapshot, "interrupts", ()) or ():
        return it.value
    for task in getattr(snapshot, "tasks", ()) or ():
        for it in task.interrupts or ():
            return it.value
    return None


async def _respond(agent, cfg: dict, thread_id: str) -> dict:
    snap = await agent.aget_state(cfg)
    msgs = snap.values.get("messages", [])
    last_h = max((i for i, m in enumerate(msgs) if isinstance(m, HumanMessage)), default=-1)
    turn = msgs[last_h + 1:]
    tool_calls = [tc["name"] for m in turn if isinstance(m, AIMessage) for tc in (m.tool_calls or [])]
    denied = sorted({m.name for m in turn if isinstance(m, ToolMessage)
                     and _text(m.content).startswith(tools.DENIED_PREFIX)})
    pending = _pending(snap)
    if pending is not None:
        return {"thread_id": thread_id, "status": "approval_required", "answer": pending.get("message", ""),
                "tool_calls": tool_calls, "denied_tools": denied, "interrupt": pending}
    answer = ""
    for m in reversed(turn):
        if isinstance(m, AIMessage) and not m.tool_calls:
            answer = _text(m.content).strip()
            break
    if not answer and turn:  # mô hình dùng hết token cho suy luận ẩn -> nhắc tổng hợp 1 lần
        res = await _state["model"].ainvoke([("system", SYSTEM_PROMPT), *msgs, HumanMessage(SYNTHESIZE)])
        answer = _text(res.content).strip()
        if answer:
            try:
                await agent.aupdate_state(cfg, {"messages": [AIMessage(content=answer)]})
            except Exception as exc:  # noqa: BLE001
                log.warning("không lưu được câu tổng hợp: %s", exc)
    return {"thread_id": thread_id, "status": "done", "answer": answer, "tool_calls": tool_calls,
            "denied_tools": denied}


async def _run_turn(claims: dict, thread_id: str, payload, message: str | None, resuming: bool,
                    name: str) -> dict:
    t0 = time.time()
    cfg_base = {"configurable": {"thread_id": _thread_key(claims, thread_id)}, "recursion_limit": 40}
    outcome = "error"
    try:
        with trace_turn(name, _thread_key(claims, thread_id), claims["sub"],
                        {"message": message, "resume": resuming}) as (span, callbacks):
            agent = await _agent(claims, message, resuming, cfg_base, span)
            cfg = {**cfg_base, "callbacks": callbacks}
            if not resuming:
                snap = await agent.aget_state(cfg)
                if _pending(snap) is not None:  # tin nhắn mới khi đang chờ duyệt -> hủy yêu cầu đang treo
                    await agent.ainvoke(Command(resume={"approved": False, "by": "hệ thống (tin nhắn mới)"}), cfg)
            await agent.ainvoke(payload, cfg)
            out = await _respond(agent, cfg, thread_id)
            if span is not None:
                span.update(output={"status": out["status"], "answer": out["answer"][:2000],
                                    "tool_calls": out["tool_calls"], "denied_tools": out["denied_tools"]})
        outcome = out["status"]
        return out
    except MCPToolError as exc:
        log.warning("lỗi công cụ: %s", exc)
        raise HTTPException(502, f"lỗi công cụ: {exc}") from exc
    except (openai.APIConnectionError, openai.InternalServerError) as exc:
        # gateway LLM (LiteLLM) đang khởi động lại/quá tải: báo rõ, cho client thử lại; checkpoint không hỏng
        outcome = "unavailable"
        log.warning("gateway LLM không sẵn sàng: %s", type(exc).__name__)
        raise HTTPException(503, "gateway LLM tạm thời không sẵn sàng, vui lòng thử lại sau ít giây",
                            headers={"Retry-After": "15"}) from exc
    except Exception as exc:
        log.exception("chat lỗi")
        raise HTTPException(500, f"agent lỗi: {type(exc).__name__}") from exc
    finally:
        CHATS.labels(outcome).inc()
        CHAT_SECONDS.observe(time.time() - t0)


@app.post("/chat")
async def chat(body: ChatBody, claims: dict = Depends(current_claims)) -> dict:
    thread_id = body.thread_id or uuid.uuid4().hex
    return await _run_turn(claims, thread_id, {"messages": [HumanMessage(body.message)]}, body.message,
                           resuming=False, name="agent-chat")


@app.post("/chat/resume")
async def resume(body: ResumeBody, claims: dict = Depends(current_claims)) -> dict:
    if claims["role"] not in ("analyst", "admin"):
        CHATS.labels("forbidden").inc()
        raise HTTPException(403, "chỉ analyst/admin được duyệt")
    cfg = {"configurable": {"thread_id": _thread_key(claims, body.thread_id)}}
    agent = await _agent(claims, None, resuming=True)
    snap = await agent.aget_state(cfg)
    if not snap.values:
        raise HTTPException(404, "không có thread này")
    if _pending(snap) is None:
        raise HTTPException(409, "thread không có yêu cầu nào đang chờ duyệt")
    return await _run_turn(claims, body.thread_id, Command(resume={"approved": body.approve, "by": claims["sub"]}),
                           None, resuming=True, name="agent-resume")


@app.get("/threads/{thread_id}")
async def thread(thread_id: str, claims: dict = Depends(current_claims)) -> dict:
    agent = create_agent(_state["model"], [], checkpointer=_state["checkpointer"])
    snap = await agent.aget_state({"configurable": {"thread_id": _thread_key(claims, thread_id)}})
    msgs = snap.values.get("messages", []) if snap.values else []
    if not msgs:
        raise HTTPException(404, "không có thread này")
    last = [{"type": m.type, "content": _text(m.content)[:500],
             **({"tool_calls": [t["name"] for t in m.tool_calls]} if getattr(m, "tool_calls", None) else {})}
            for m in msgs[-6:]]
    return {"thread_id": thread_id, "messages": len(msgs),
            "checkpoint_id": snap.config["configurable"].get("checkpoint_id"),
            "pending_approval": _pending(snap), "last": last}


@app.post("/tools/call")
async def tools_call(body: ToolBody, claims: dict = Depends(current_claims)) -> JSONResponse:
    """Gọi trực tiếp một công cụ với quyền của người gọi (để đối chiếu sự thật). Vẫn áp ma trận quyền."""
    if body.tool not in auth.TOOL_ROLES:
        raise HTTPException(404, f"không có công cụ {body.tool}")
    try:
        auth.check_tool(claims["role"], body.tool)
    except auth.Forbidden as exc:
        tools.TOOL_DENIED.labels(tool=body.tool, role=claims["role"]).inc()
        raise HTTPException(403, str(exc)) from exc
    try:
        if body.tool == "run_python":
            result = await gateway.sandbox_run(str(body.args.get("code", "")))
        elif body.tool == "ask_research_agent":
            result = await gateway.ask_research(str(body.args.get("question", "")))
        else:
            result = await gateway.mcp_call(body.tool, body.args, claims["_token"])
    except MCPToolError as exc:
        status = exc.status or (400 if "THAM SỐ" in str(exc) else 502)
        if str(exc).startswith(tools.DENIED_PREFIX):
            status = 403
        return JSONResponse(status_code=status, content={"tool": body.tool, "error": str(exc)})
    return JSONResponse({"tool": body.tool, "result": result})


@app.get("/sandbox/probe")
async def sandbox_probe(claims: dict = Depends(current_claims)) -> dict:
    return await gateway.sandbox_probe()
