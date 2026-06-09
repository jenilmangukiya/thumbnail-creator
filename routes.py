from imagekitio.types.folders import job_get_response
from typing import List
import os
import logging
import asyncio
import json

from fastapi import APIRouter, Depends, HTTPException, UploadFile, File
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from sqlmodel import Session, select

from database import get_session
from models import Job, Thumbnail

from services.generator import process_job, STYLE_ORDER
from services.imagekit_service import get_varients, upload_file

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api")


class CreateJobRequest(BaseModel):
    prompt: str
    num_thumbnails: int = 1
    headshot_url: str


class CreateJobRespinse(BaseModel):
    job_id: str


class ThumbnailResponse(BaseModel):
    id: str
    style_name: str
    imagekit_url: str | None = None
    status: str
    error_message: str | None = None
    varients: dict | None = None


class GetJobResponse(BaseModel):
    job_id: str
    status: str
    thumbnails: list[ThumbnailResponse]


class JobResponse(BaseModel):
    id: int
    prompt: str
    num_thumbnails: int
    status: str
    thumbnail: List[ThumbnailResponse]


@router.post("/upload-headshot")
async def upload_headshot(
    file: UploadFile = File(...),
):
    contents = await file.read()
    url = upload_file(
        file_bytes=contents,
        file_name=file.filename or "headshot.jpg",
        folder_path="headshots",
        content_type=file.content_type or "image/png",
    )
    return {"url": url}


@router.post("/job", response_model=CreateJobRespinse)
async def create_job(
    request: CreateJobRequest,
    session: Session = Depends(get_session),
):
    if request.num_thumbnails < 1 or request.num_thumbnails > 3:
        raise HTTPException(
            status_code=400, detail="Number of thumbnails must be between 1 and 3"
        )
    job = Job(
        promote=request.promote,
        headshot_url=request.headshot_url,
        num_thumbnails=request.num_thumbnails,
    )
    session.add(job)

    styles = STYLE_ORDER[: request.num_thumbnails]
    for style_name in styles:
        thumb = Thumbnail(
            job_id=job.id,
            style_name=style_name,
        )
        session.add(thumb)
    session.commit()

    # Fire and forgot style genration
    asyncio.create_task(process_job(job.id))

    return CreateJobRespinse(job_id=job.id)


@router.get("/jobs/{job_id}", response_model=JobResponse)
async def get_job(
    job_id: str,
    session: Session = Depends(get_session),
):
    job = session.get(Job, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    thumbnails = session.exec(select(Thumbnail).where(Thumbnail.job_id == job.id)).all()
    thumb_response = []
    for t in thumbnails:
        varients = get_varients(t.imagekit_url)
        thumb_response.append(
            ThumbnailResponse(
                id=t.id,
                style_name=t.style_name,
                imagekit_url=t.imagekit_url,
                status=t.status,
                error_message=t.error_message,
                varients=varients,
            )
        )
    return JobResponse(
        id=job.id,
        prompt=job.prompt,
        num_thumbnails=job.num_thumbnails,
        status=job.status,
        thumbnail=thumb_response,
    )


@router.get("/jobs/{job_id}/stream")
async def stream_job(job_id: str, session: Session = Depends(get_session)):
    async def event_generator():
        from database import engine

        sent_thumbnails = set()

        while True:
            with Session(engine) as session:
                job = session.get(Job, job_id)
                if not job:
                    yield f"event: error\ndata: {json.dumps({'error':'Job not found'})}\n\n"
                    return
                thumbnails = session.exec(
                    select(Thumbnail).where(Thumbnail.job_id == job_id)
                ).all()

                for t in thumbnails:
                    if t.id in sent_thumbnails:
                        continue
                    if t.status == "uploaded":
                        varients = get_varients(t.imagekit_url)
                        yield f"event: thumbnail_ready\ndata: {json.dumps({'thumbnail':{
                            "id": t.id,
                            "style_name": t.style_name,
                            "imagekit_url": t.imagekit_url,
                            "status": t.status,
                            "varients": varients,
                        }})}\n\n"
                        sent_thumbnails.add(t.id)
                    elif t.status == "failed":
                        yield f"event: thumbnail_failed\ndata: {json.dumps({'thumbnail':{
                            "id": t.id,
                            "style_name": t.style_name,
                            "status": t.status,
                            "error": t.error_message,
                        }})}\n\n"
                        sent_thumbnails.add(t.id)

                all_done = all(t.status in ["uploaded", "failed"] for t in thumbnails)
                if all_done and len(sent_thumbnails) == len(thumbnails):
                    data = json.dumps({"job_id": job_id, "status": job.status})
                    yield f"event: job_completed\ndata: {data}\n\n"
                    return

            await asyncio.sleep(1.5)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-accel-Buffering": "no",
        },
    )
