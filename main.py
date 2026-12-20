import os
import base64
from dotenv import load_dotenv
from typing import Literal
import json
from pathlib import Path
from pydantic import BaseModel, Field
from langchain_groq import ChatGroq
from langchain_core.prompts import ChatPromptTemplate
from confluent_kafka import Consumer

load_dotenv()
GROQ_API_KEY=os.getenv("API_TOKEN")
KAFKA_HOST=os.getenv("KAFKA_HOST")
TOPIC = os.getenv("TOPIC")

DOCS_DIR = Path("./docs").resolve()

if not all([GROQ_API_KEY, KAFKA_HOST, TOPIC]):
    raise RuntimeError("Missing environment variables: API_TOKEN, KAFKA_HOST or TOPIC")

class IncidentReport(BaseModel):
    important: Literal["High", "Medium", "Low"] = Field(
        description="Importance level"
    )
    details: str = Field(description="Document details on a single line")


def load_file_as_base64(file_path: str | Path, base_dir: Path = DOCS_DIR) -> str:
    """Safely reads a file from `base_dir` and returns its Base64 encoding"""
    resolved = (base_dir / Path(file_path).name).resolve()
    if resolved.parent != base_dir and base_dir not in resolved.parents:
        raise ValueError(f"Path outside the allowed directory: {file_path}")
    if not resolved.is_file():
        raise FileNotFoundError(f"File not found: {resolved}")

    return base64.b64encode(resolved.read_bytes()).decode("ascii")

# Inicializar el modelo con Groq (puedes pasar api_key explícitamente o dejar que lea os.environ["GROQ_API_KEY"])
model = ChatGroq(
    model="openai/gpt-oss-120b",
    temperature=0.1,
    api_key=GROQ_API_KEY
)
structured_model = model.with_structured_output(IncidentReport)
system_block = "You are a technical assistant. Give short."

format_block=(
    "Returns exactly 2 lines:\n"
    "Important: <High|Medium|Low>\n"
    "Details: <One line>:\n"
)

task_block = (
    "document_name: {document_name}\n"
    "content: {content}\n"
)

chat_prompt = ChatPromptTemplate.from_messages([
    ("system", system_block),
    ("human", task_block),
])

chain = chat_prompt | structured_model

consumer = Consumer({
    "bootstrap.servers": KAFKA_HOST,
    "group.id": "docs-analyzer-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,  # Commit manual tras analizar bien
})
consumer.subscribe([TOPIC])

def process_document(meta: dict, content: str) -> None:
    report: IncidentReport = chain.invoke({
        "document_name": meta.get("filename"),
        "content": content
    })

    if report.important == "Low":
        print(f"[LOW] {report.details}")
    elif report.important == "Medium":
        print(f"[MEDIUM] {report.details}")
    elif report.important == "High":
        print(f"[HIGH] {report.details}")

    print(report.model_dump())

try:
    while True:
        message = consumer.poll(timeout=1.0)
        if message is None:
            continue
        if message.error():
            print(f"Error: {message.error()}")
            continue
        
        event = json.loads(message.value().decode("utf-8"))
        base64_content = load_file_as_base64(DOCS_DIR / event.get("filename"))
        process_document(event, base64_content)
        consumer.commit(message=message, asynchronous=False)
finally:
    consumer.close()








