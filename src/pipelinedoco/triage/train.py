"""Trains the two local triage models on the `train` split, and logs them to MLflow."""

import importlib
import tempfile
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from statistics import fmean
from typing import Any

from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import TriageExample, TriagePrediction
from pipelinedoco.triage import evaluation, models

FOLDS = 5
BASE_MODEL = "google/bert_uncased_L-2_H-128_A-2"
REVISION = "30b0a37ccaaa32f332884b96992754e246e48c5f"
BASE_FOLDER = (
    warehouse.DATA / "models" / f"models--{BASE_MODEL.replace('/', '--')}" / "snapshots" / REVISION
)
# Only scores of the folds may change these, and only before a test split is scored.
SETTINGS: dict[str, Any] = {"epochs": 8, "batch": 16, "learning_rate": 5e-5}


def folds(
    examples: Sequence[TriageExample],
) -> Iterator[tuple[list[TriageExample], list[TriageExample]]]:
    """Five times: what to train on, and what to score. Near-duplicates stay on one side."""
    from sklearn.model_selection import StratifiedGroupKFold

    splitter = StratifiedGroupKFold(FOLDS, shuffle=True, random_state=models.SEED)
    labels, groups = [e.label for e in examples], [e.group for e in examples]
    for fit, held_out in splitter.split(labels, labels, groups):
        yield [examples[i] for i in fit], [examples[i] for i in held_out]


def bert_is_here() -> bool:
    return (BASE_FOLDER / "vocab.txt").exists()


def _torch() -> Any:
    """Untyped, so that mypy says the same with and without the `train` group installed."""
    return importlib.import_module("torch")


def tensors(tokenizer: Any, texts: Sequence[str]) -> tuple[Any, Any]:
    torch = _torch()
    encoded = tokenizer.encode_batch(list(texts))
    return torch.tensor([e.ids for e in encoded]), torch.tensor([e.attention_mask for e in encoded])


def fit_bert(examples: Sequence[TriageExample]) -> tuple[Any, Any]:
    """The base model with all its layers trained, and its tokenizer."""
    from tokenizers import BertWordPieceTokenizer
    from transformers import AutoModelForSequenceClassification

    if not bert_is_here():
        raise ValueError(f"{BASE_MODEL} is missing, it belongs in {BASE_FOLDER}")
    torch = _torch()
    torch.set_num_threads(models.THREADS)
    torch.manual_seed(models.SEED)
    model = AutoModelForSequenceClassification.from_pretrained(
        str(BASE_FOLDER),
        num_labels=len(models.LABELS),
        attn_implementation="eager",
        local_files_only=True,
        return_dict=False,  # a plain tuple, which the ONNX export needs
    )
    tokenizer = BertWordPieceTokenizer(str(BASE_FOLDER / "vocab.txt"))
    tokenizer.enable_truncation(models.MAX_TOKENS)
    tokenizer.enable_padding()

    labels = torch.tensor([models.LABELS.index(e.label) for e in examples])
    counts = torch.bincount(labels, minlength=len(models.LABELS))
    present = int((counts > 0).sum())
    loss_of = torch.nn.CrossEntropyLoss(len(examples) / (present * counts.clamp(min=1)).float())
    optimizer = torch.optim.AdamW(model.parameters(), lr=SETTINGS["learning_rate"])
    model.train()
    for _ in range(SETTINGS["epochs"]):
        for batch in torch.randperm(len(examples)).split(SETTINGS["batch"]):
            ids, mask = tensors(tokenizer, [examples[i].text for i in batch.tolist()])
            optimizer.zero_grad()
            loss_of(model(ids, mask)[0], labels[batch]).backward()
            optimizer.step()
    return model.eval(), tokenizer


def export(model: Any, tokenizer: Any) -> bytes:
    """One ONNX file with the tokenizer inside, so that the agent needs no torch."""
    torch = _torch()
    ids, mask = tensors(tokenizer, ["one text", "another text that is longer"])
    dynamic = {0: torch.export.Dim.DYNAMIC, 1: torch.export.Dim.DYNAMIC}
    program = torch.onnx.export(
        model,
        (ids, mask),
        input_names=["input_ids", "attention_mask"],
        output_names=["logits"],
        dynamic_shapes=(dynamic, dynamic),
        verbose=False,
    )
    proto = program.model_proto
    proto.metadata_props.add(key="tokenizer", value=tokenizer.to_str())
    return bytes(proto.SerializeToString())


def train_bert(examples: Sequence[TriageExample]) -> bytes:
    return export(*fit_bert(examples))


Fit = Callable[[list[TriageExample]], bytes]
Predict = Callable[[bytes, Sequence[str]], list[TriagePrediction]]
TRAINERS: dict[models.LocalModel, tuple[Fit, Predict, dict[str, Any]]] = {
    "tfidf_logreg": (models.train_tfidf, models.predict_tfidf, {"ngrams": "1-2"}),
    "finetuned": (
        train_bert,
        models.predict_bert,
        SETTINGS | {"base": BASE_MODEL, "revision": REVISION, "max_tokens": models.MAX_TOKENS},
    ),
}


def run() -> dict[str, Any]:
    """Score both models on folds of `train`, train them on all of it, and keep the files."""
    examples = [example for example in evaluation.load_examples() if example.split == "train"]
    if not examples:
        raise ValueError("The dataset has no training examples")
    problems = evaluation.not_frozen()
    # A trial of uncommitted code is logged, but `triage-eval run` will not find it.
    version = "" if problems else evaluation.protocol()
    store, experiment = models.tracking()
    trained = {}
    for name, (fit, predict, settings) in TRAINERS.items():
        scores = []
        for used, held_out in folds(examples):
            answers = predict(fit(used), [example.text for example in held_out])
            scores.append(evaluation.score(held_out, answers)["macro_f1"])
        artifact = fit(examples)

        run_id = store.create_run(experiment, tags={"kind": name, "protocol": version}).info.run_id
        for key, value in (settings | {"seed": models.SEED, "examples": len(examples)}).items():
            store.log_param(run_id, key, value)
        store.log_param(run_id, "dataset_md5", evaluation.dataset_md5())
        for fold, value in enumerate(scores):
            store.log_metric(run_id, "fold_macro_f1", value, step=fold)
        store.log_metric(run_id, "mean_macro_f1", fmean(scores))
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "model.bin").write_bytes(artifact)
            store.log_artifact(run_id, str(Path(folder) / "model.bin"))
        store.set_terminated(run_id)
        trained[name] = {
            "run_id": run_id,
            "fold_macro_f1": scores,
            "mean_macro_f1": round(fmean(scores), 4),
            "bytes": len(artifact),
        }
    return {"examples": len(examples), "protocol": version, "problems": problems, "models": trained}
