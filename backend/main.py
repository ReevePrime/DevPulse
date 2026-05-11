from fastapi import FastAPI, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List
import os
from sqlmodel import SQLModel, Field, create_engine, Session, Relationship, select
from dotenv import load_dotenv
import httpx
from datetime import datetime


load_dotenv()


engine = create_engine("sqlite:///backend/database.db")


def get_session():
    with Session(engine) as session:
        yield session


class Repo(SQLModel, table=True):
    id: int = Field(primary_key=True)
    owner: str
    name: str
    last_synced_at: str | None = Field(default=None)


class PullRequest(SQLModel, table=True):
    id: str = Field(primary_key=True)       # GitHub IDs are strings
    type: str = Field(max_length=50)
    created_at: str = Field(max_length=50)
    actor_login: str | None = Field(default=None, max_length=100)
    repo_name: str | None = Field(default=None, max_length=200)

    # PR-specific (nullable since other event types won't have these)
    pr_action: str | None = Field(
        default=None, max_length=50)   # opened/merged/closed
    pr_number: int | None = Field(default=None)
    pr_base_ref: str | None = Field(default=None, max_length=200)
    pr_head_ref: str | None = Field(default=None, max_length=200)

    # Push-specific
    push_ref: str | None = Field(
        default=None, max_length=200)   # e.g. refs/heads/main
    push_commit_count: int | None = Field(default=None)

    # Issues
    issue_action: str | None = Field(default=None, max_length=50)
    issue_number: int | None = Field(default=None)


SQLModel.metadata.create_all(engine)


app = FastAPI(
    title="Title of my app",
    description="Description of the API",
    version="0.1.0",
    docs_url="/docs"
)

# Base url, then fallback
origins = os.getenv("ALLOWED_ORIGINS", "http://localhost:5173").split(",")

app.add_middleware(
    CORSMiddleware,
    # Which domains can talk to your API (defined above)
    allow_origins=origins,
    allow_credentials=True,  # Allows cookies & auth headers to be sent
    allow_methods=["GET", "POST", "DELETE"],  # Allowed HTTP methods
    # Request headers. Avoid using ["*"] to reduce attack surface
    allow_headers=["Authorization", "Content-Type"],
)

memory_db = {"elements": []}

BASE_URL = "https://api.github.com"


@app.get("/health")
async def health_check():
    return {"status": "ok"}


@app.post("/ingest/{owner}/{repo}")
async def ingest_repo(owner: str, repo: str, db: Session = Depends(get_session)):
    async with httpx.AsyncClient() as client:
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

        r = await client.get(f"{BASE_URL}/repos/{owner}/{repo}/events", headers=headers)
        response_headers = r.headers.get("Link")
        events = r.json()

        github_repo_id = events[0].get(
            "repo", {}).get("id") if events else None
        db_repo = db.get(Repo, github_repo_id) if github_repo_id else None
        last_synced_at = db_repo.last_synced_at if db_repo else None

        total_synced = 0
        should_continue = True

        while should_continue:
            for event in events:
                if last_synced_at and event["created_at"] <= last_synced_at:
                    should_continue = False
                    break
                payload = event.get("payload", {})
                pr = payload.get("pull_request", {})

                db.merge(PullRequest(
                    id=event["id"],
                    type=event["type"],
                    created_at=event["created_at"],
                    actor_login=event.get("actor", {}).get(
                        "login"),  # who triggered the event
                    repo_name=event.get("repo", {}).get("name"),

                    # PR fields
                    pr_action=payload.get(
                        "action") if event["type"] == "PullRequestEvent" else None,
                    pr_number=payload.get("number"),
                    pr_base_ref=pr.get("base", {}).get(
                        "ref"),  # Targeted branch
                    pr_head_ref=pr.get("head", {}).get("ref"),  # Source branch

                    # Push fields
                    push_ref=payload.get(
                        "ref") if event["type"] == "PushEvent" else None,
                    push_commit_count=payload.get(
                        "size") if event["type"] == "PushEvent" else None,

                    # Issue fields
                    issue_action=payload.get(
                        "action") if event["type"] == "IssuesEvent" else None,
                    issue_number=payload.get("issue", {}).get("number"),
                ))
                db.merge(Repo(
                    id=event.get("repo", {}).get("id"),
                    owner={owner},
                    name={repo},
                    last_synced_at=datetime.now()))
    db.commit()
    return {"status": "ok", "events_synced": len(events)}


@app.get("/events")
async def events():
    r = httpx.get(f"{BASE_URL}/events")
    return r.json()
