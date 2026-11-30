"""Huella de FinBERT: puntúa titulares fijos y escribe JSON por stdout.

Sirve para comparar dos runtimes (por ejemplo torch con CUDA contra torch solo CPU).
Se corre dentro de la imagen, desde /app:
    docker run --rm -i -v cocos_copilot_hf_cache:/app/.cache/huggingface <imagen> python - < tools/finbert_fingerprint.py
Usa el mismo modelo, revisión, threads y max_length que producción (src/analysis/nlp_scorer.py).
"""
import json
import logging
import sys

logging.basicConfig(stream=sys.stderr, level=logging.WARNING)

HEADLINES = [
    "Nvidia beats earnings expectations and raises full-year guidance",
    "Apple shares fall after iPhone sales miss analyst estimates",
    "Tesla recalls 200,000 vehicles over steering defect",
    "Federal Reserve holds rates steady, signals two cuts next year",
    "Oil prices slump as OPEC+ agrees to boost output",
    "Microsoft announces $60 billion share buyback program",
    "Intel warns of weaker demand, cuts revenue forecast",
    "Mercado Libre posts record quarterly revenue in Latin America",
    "YPF production rises 12% on Vaca Muerta shale growth",
    "Grupo Financiero Galicia reports lower net income as inflation eases",
    "Argentina country risk drops to lowest level in seven years",
    "Bank shares tumble after regulator opens investigation",
    "Amazon Web Services outage disrupts thousands of companies",
    "Pfizer drug fails late-stage trial, shares drop 8%",
    "Chevron completes acquisition of Hess after arbitration win",
    "Exxon Mobil keeps dividend unchanged",
    "Micron sees record demand for high-bandwidth memory chips",
    "AMD unveils new data center GPU to compete with Nvidia",
    "S&P 500 closes flat ahead of inflation data",
    "Company files for Chapter 11 bankruptcy protection",
    "Analysts upgrade Meta to buy citing strong ad growth",
    "Boeing deliveries fall short amid production problems",
    "Gold hits record high as investors seek safety",
    "Treasury yields climb after strong jobs report",
    "Retail sales unexpectedly decline in October",
    "Netflix subscriber growth slows but profit beats",
    "Walmart raises outlook on resilient consumer spending",
    "Visa and Mastercard face antitrust lawsuit over fees",
    "The company will hold its annual shareholder meeting in May",
    "Shares were unchanged in early trading",
]


def main() -> None:
    import torch
    import transformers

    from src.analysis import nlp_scorer

    runtime = nlp_scorer.FinBertRuntime(nlp_scorer.DEFAULT_MODEL, nlp_scorer.DEFAULT_MODEL_REVISION)
    rows = [{"text": text, **runtime.classify(text)} for text in HEADLINES]
    json.dump({
        "torch": torch.__version__,
        "cuda_build": torch.version.cuda,
        "transformers": transformers.__version__,
        "model": nlp_scorer.DEFAULT_MODEL,
        "revision": nlp_scorer.DEFAULT_MODEL_REVISION,
        "threads": nlp_scorer.DEFAULT_TORCH_THREADS,
        "max_length": nlp_scorer.DEFAULT_MAX_LENGTH,
        "rows": rows,
    }, sys.stdout, indent=1)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
