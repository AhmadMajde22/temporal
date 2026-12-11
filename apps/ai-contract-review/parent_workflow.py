import asyncio
import json
import textwrap
from dataclasses import dataclass
from datetime import timedelta
from typing import List, Optional

import json_repair
from prompts import _REVISION_PROMPT, _SYNTHESIS_PROMPT
from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError
from temporalio.workflow import ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from activites import CallLLMInput, call_llm
    from child_workflow import PDFSummaryInput, PDFSummaryWorkflow


DEFAULT_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=3),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=60),
    maximum_attempts=4,
)


@dataclass
class ContractReviewInput:
    s3_paths: list
    max_revisions: int = 2


@dataclass
class ContractReviewOutput:
    report: str
    sources: list
    approved_by: str


@workflow.defn
class ContractReviewWorkflow:

    def __init__(self) -> None:
        self._status: str = "processing"
        self._summaries: list = []
        self._report: str = ""

        self._review_decision: Optional[str] = None
        self._review_feedback: str = ""
        self._approved_by: str = ""

    @workflow.query
    def get_status(self) -> dict:
        return {
            "status": self._status,
            "pdfs_processed": len(self._summaries),
            "report_preview": json.dumps(self._report, ensure_ascii=False)[:500],
            "approved_by": self._approved_by,
        }

    @workflow.query
    def get_report(self) -> dict:
        return {
            "status": self._status,
            "report": json.dumps(self._report, ensure_ascii=False),
            "approved_by": self._approved_by,
            "sources": [s["s3_path"] for s in self._summaries],
        }

    @workflow.signal
    async def assign_reviewer(self, name: str) -> None:
        self._approved_by = name

    @workflow.update
    async def submit_decision(self, decision: str, feedback: str = "") -> str:
        self._review_decision = decision
        self._review_feedback = feedback

        return f"Decision '{decision}' recorded"

    @submit_decision.validator
    def validate_decision(self, decision: str, feedback: str = "") -> None:
        if decision not in ("approve", "revise"):
            raise ValueError(f"Must be 'approve' or 'revise', got {decision}")

        if decision == "revise" and not feedback.strip():
            raise ValueError("Feedbaack is required when requesting a revision.")

    @workflow.run
    async def run(self, params: ContractReviewInput) -> ContractReviewOutput:

        self._status = "extracting"

        workflow.logger.info(f"Fanning out to {len(params.s3_paths)} child workflows")

        workflow_id = workflow.info().workflow_id
        workflow_task_queue = workflow.info().task_queue

        handles = await asyncio.gather(
            *[
                workflow.start_child_workflow(
                    PDFSummaryWorkflow.run,
                    PDFSummaryInput(s3_path=current_s3_path),
                    id=f"{workflow_id}-pdf-{idx+1}",
                    task_queue=workflow_task_queue,
                    parent_close_policy=ParentClosePolicy.ABANDON,
                )
                for idx, current_s3_path in enumerate(params.s3_paths)
            ]
        )

        raw_results = await asyncio.gather(*handles, return_exceptions=True)

        for i, res in enumerate(raw_results):
            if isinstance(res, Exception):
                workflow.logger.warning(f"PDF {i} failed: {res}")

            else:
                self._summaries.append(
                    {
                        "s3_path": res.s3_path,  # type: ignore
                        "summary": res.summary,  # type: ignore
                        "key_risks": res.key_risks,  # type: ignore
                    }
                )

        if len(self._summaries) == 0:
            raise ApplicationError("All Pdfs failed to process.")

        self._status = "anaalyzing"
        workflow.logger.info(f"Synthesizing {len(self._summaries)} summaries")

        combined_summary = "\n\n".join(
            [
                f"**Contract {i+1}** (`{summary['s3_path']}`):\n"
                f"Summary: {summary['summary']}\n"
                f"Risks: {summary['key_risks']}"
                for i, summary in enumerate(self._summaries)
            ]
        )

        llm_prompt = _SYNTHESIS_PROMPT.format(
            summaries=combined_summary, n=len(self._summaries)
        )

        llm_result = await workflow.execute_activity(
            call_llm,
            CallLLMInput(prompt=llm_prompt),
            retry_policy=DEFAULT_RETRY_POLICY,
            start_to_close_timeout=timedelta(minutes=3),
            heartbeat_timeout=timedelta(seconds=180),
        )

        self._report = json_repair.loads(llm_result.content)  # type: ignore

        for revision_no in range(params.max_revisions + 1):
            self._status = "awaiting-review"

            workflow.logger.info(f"waiting for human review (cycle {revision_no})")

            self._review_decision = None

            try:
                await workflow.wait_condition(lambda: self._review_decision is not None, timeout=timedelta(days=3))
            except asyncio.TimeoutError:
                workflow.logger.warning("Review Timed out after 3 days auto completing")
                break

            if self._review_decision == "approve":
                workflow.logger.info(f"Approved by: {self._approved_by}")
                break

            self._status = "reevising"
            workflow.logger.info(f"Revising - feedbak: {self._review_feedback}")

            llm_prompt = _REVISION_PROMPT.format(
                report=json.dumps(self._report, ensure_ascii=False, indent=2),
                feedback=self._review_feedback,
            )

            revised_report = await workflow.execute_activity(
                call_llm,
                CallLLMInput(prompt=llm_prompt),
                start_to_close_timeout=timedelta(minutes=3),
                heartbeat_timeout=timedelta(seconds=180),
                retry_policy=DEFAULT_RETRY_POLICY,
            )
            self._report = json_repair.loads(revised_report.content)  # type: ignore

        self._status = "completed"

        return ContractReviewOutput(
            report=self._report,
            sources=[s["s3_path"] for s in self._summaries],
            approved_by=self._approved_by,
        )
