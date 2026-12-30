"""Training on handmade examples: what is read, what is saved, and that ONNX changes nothing."""

from __future__ import annotations

from pathlib import Path

import pytest
from test_triage_models import examples

from pipelinedoco.adapters import git
from pipelinedoco.core.contracts import TriageExample
from pipelinedoco.triage import evaluation, models, train


def test_training_never_reads_a_test_split(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data = [e for split in ("train", *evaluation.TEST_SPLITS) for e in examples(6, split)]
    read: list[TriageExample] = []

    def fit(given: list[TriageExample]) -> bytes:
        read.extend(given)
        return models.train_tfidf(given)

    monkeypatch.setattr(evaluation, "load_examples", lambda: data)
    monkeypatch.setattr(evaluation, "not_frozen", lambda: [])
    monkeypatch.setattr(evaluation, "dataset_md5", lambda: "md5")
    monkeypatch.setattr(git, "code_id", lambda paths: "a" * 64)
    monkeypatch.setattr(models, "MLRUNS", tmp_path / "mlruns")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "")
    monkeypatch.setitem(train.TRAINERS, "tfidf_logreg", (fit, models.predict_tfidf, {"c": 1}))
    monkeypatch.setitem(train.TRAINERS, "finetuned", (fit, models.predict_tfidf, {"c": 2}))

    result = train.run()

    assert {e.split for e in read} == {"train"}
    assert len(result["models"]["finetuned"]["fold_macro_f1"]) == train.FOLDS
    # The scored artifact is the one that was trained under this protocol.
    artifact, run_id = models.load_artifact("finetuned", evaluation.protocol())
    assert run_id == result["models"]["finetuned"]["run_id"]
    assert models.predict_tfidf(artifact, [data[0].text])[0].action == data[0].label
    with pytest.raises(ValueError, match="doco model train"):
        models.load_artifact("finetuned", "another protocol")


def test_folds_never_split_a_group() -> None:
    data = [
        e.model_copy(update={"group": e.group[:-1] + str(e.variant // 2)}) for e in examples(12)
    ]
    for fit, held_out in train.folds(data):
        assert not {e.group for e in fit} & {e.group for e in held_out}


def test_onnx_and_torch_agree(monkeypatch: pytest.MonkeyPatch) -> None:
    torch = pytest.importorskip("torch")
    pytest.importorskip("onnxscript")
    if not train.bert_is_here():
        pytest.skip("the base model is not in data/models")
    monkeypatch.setitem(train.SETTINGS, "epochs", 1)
    data = examples(6)
    model, tokenizer = train.fit_bert(data)
    texts = [data[0].text, "short", "word " * 400]
    with torch.no_grad():
        ids, mask = train.tensors(tokenizer, texts)
        expected = torch.softmax(model(ids, mask)[0], -1).max(-1)
    answers = models.predict_bert(train.export(model, tokenizer), texts)
    assert [a.action for a in answers] == [models.LABELS[i] for i in expected.indices]
    assert [a.confidence for a in answers] == pytest.approx(expected.values.tolist(), abs=1e-4)
