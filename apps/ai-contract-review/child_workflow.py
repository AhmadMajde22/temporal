from dataclasses import dataclass
from datetime import timedelta

import json_repair
from prompts import _SUMMARY_PROMPT
from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from activites import CallLLMInput, ExtractPDFInput, call_llm, extract_pdf


@dataclass
class PDFSummaryInput:
    s3_path: str


@dataclass(frozen=True)
class PDFSummaryOutput:
    s3_path: str
    summary: str
    key_risks: str


DEFAULT_RETRY_POLICY = RetryPolicy(
    initial_interval=timedelta(seconds=3),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=60),
    maximum_attempts=4,
)


@workflow.defn
class PDFSummaryWorkflow:

    @workflow.run
    async def run(self, params: PDFSummaryInput) -> PDFSummaryOutput:

        extracted_md = await workflow.execute_activity(
            extract_pdf,
            ExtractPDFInput(s3_path=params.s3_path),
            retry_policy=DEFAULT_RETRY_POLICY,
            start_to_close_timeout=timedelta(minutes=20),
            heartbeat_timeout=timedelta(seconds=30),
        )

        prompt = _SUMMARY_PROMPT.format(text=extracted_md.markdown_text[:5_000])
        llm_result = await workflow.execute_activity(
            call_llm,
            CallLLMInput(prompt=prompt),
            retry_policy=DEFAULT_RETRY_POLICY,
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=180),
        )

        parsed_output = json_repair.loads(llm_result.content)

        return PDFSummaryOutput(
            s3_path=params.s3_path,
            summary=parsed_output.get("summary", ""),  # type: ignore
            key_risks=parsed_output.get("key_risks", "[]"),  # type: ignore
        )
