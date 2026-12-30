import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Optional

from config.settings import (
    PIPER_BIN,
    PIPER_LENGTH_SCALE,
    PIPER_MODEL_DIR,
    PIPER_MODEL_NAME,
    PIPER_TIMEOUT,
)
from observability.logging import get_logger

logger = get_logger(__name__)


class PiperTTS:
    """Text-to-speech menggunakan binary Piper."""

    def __init__(
        self,
        model_dir: str = PIPER_MODEL_DIR,
        model_name: Optional[str] = PIPER_MODEL_NAME or None,
        piper_bin: Optional[str] = PIPER_BIN or None,
        length_scale: float = PIPER_LENGTH_SCALE,
    ):
        self._model_dir = Path(model_dir)
        self._length_scale = length_scale
        self._piper_bin = piper_bin or self._find_piper_bin()
        self._model_path, self._config_path = self._resolve_model(model_name)

        logger.info(
            "PiperTTS initialized | bin=%s | model=%s | config=%s | length_scale=%s",
            self._piper_bin, self._model_path, self._config_path, self._length_scale,
        )

    def _resolve_model(self, model_name: Optional[str]):
        if not self._model_dir.exists():
            raise FileNotFoundError(
                f"Piper model directory not found: {self._model_dir}"
            )
        if model_name:
            onnx_path = self._model_dir / f"{model_name}.onnx"
            config_path = self._model_dir / f"{model_name}.onnx.json"
        else:
            onnx_candidates = sorted(self._model_dir.glob("*.onnx"))
            if not onnx_candidates:
                raise FileNotFoundError(f"No .onnx model found in {self._model_dir}")
            onnx_path = onnx_candidates[0]
            config_path = Path(f"{onnx_path}.json")
        if not onnx_path.exists():
            raise FileNotFoundError(f"Piper model not found: {onnx_path}")
        return onnx_path, config_path

    def _find_piper_bin(self) -> str:
        found = shutil.which("piper")
        if found:
            return found
        candidates = [
            self._model_dir.parent / "piper",
            self._model_dir.parent.parent / "piper",
            self._model_dir.parent.parent.parent / "piper",
            Path("/usr/local/bin/piper"),
            Path("/usr/bin/piper"),
        ]
        for candidate in candidates:
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return str(candidate)
        current = self._model_dir
        for _ in range(4):
            current = current.parent
            for p in current.glob("*piper*"):
                if p.is_file() and os.access(p, os.X_OK):
                    return str(p)
        raise FileNotFoundError(
            "Piper binary not found. Set piper_bin explicitly or install piper."
        )

    def synthesize(self, text: str, output_wav: Optional[str] = None) -> bytes:
        if not text or not text.strip():
            raise ValueError("Text to synthesize cannot be empty")

        text = text.strip()
        tmp_path = None
        target_path = Path(output_wav) if output_wav else None

        if target_path is None:
            tmp_fd, tmp_name = tempfile.mkstemp(suffix=".wav")
            tmp_path = Path(tmp_name)
            os.close(tmp_fd)
            target_path = tmp_path

        try:
            cmd = [
                self._piper_bin,
                "--model", str(self._model_path),
                "--config", str(self._config_path),
                "--length_scale", str(self._length_scale),
                "--output_file", str(target_path),
            ]

            logger.info("Running piper | text_len=%d", len(text))
            proc = subprocess.run(
                cmd,
                input=text.encode("utf-8"),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=PIPER_TIMEOUT,
            )

            if proc.returncode != 0:
                stderr = proc.stderr.decode("utf-8", errors="replace")
                raise RuntimeError(f"Piper failed: {stderr}")

            wav_bytes = target_path.read_bytes()
            logger.info("Piper synthesized | bytes=%d", len(wav_bytes))
            return wav_bytes

        except subprocess.TimeoutExpired as exc:
            raise TimeoutError("Piper synthesis timed out") from exc
        finally:
            if tmp_path is not None and tmp_path.exists():
                tmp_path.unlink(missing_ok=True)