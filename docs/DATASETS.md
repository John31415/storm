# STORM — Datasets

Este directorio contiene los datasets utilizados para experimentar y evaluar los algoritmos de entrenamiento de STORM.

## Fuentes

| Directorio | Archivos | Fuente |
|---|---|---|
| `auto-mpg/` | `auto-mpg.csv` | [scikit-learn/auto-mpg — Hugging Face](https://huggingface.co/datasets/scikit-learn/auto-mpg) |
| `spotify-tracks/` | `spotify-tracks.csv` | [maharshipandya/spotify-tracks-dataset — Hugging Face](https://huggingface.co/datasets/maharshipandya/spotify-tracks-dataset) |
| `ag-news/` | `ag-news-train.jsonl`, `ag-news-test.jsonl` | [sh0416/ag_news — Hugging Face](https://huggingface.co/datasets/sh0416/ag_news) |
| `digit-recognizer/` | `digit-recognizer-train.csv`, `digit-recognizer-test.csv`, `digit-recognizer-sample_submission.csv` | [Digit Recognizer — Kaggle](https://www.kaggle.com/competitions/digit-recognizer/data) |

### Auto MPG

Dataset clásico de regresión para predecir el consumo de combustible de automóviles. El CSV procede del repositorio `scikit-learn/auto-mpg` en Hugging Face, que proporciona una versión tabular del conjunto Auto MPG.

### Spotify Tracks

Conjunto de 114 000 canciones con atributos musicales, popularidad y género. Se utiliza la copia pública del dataset de `maharshipandya` alojada en Hugging Face. El archivo original se distribuye como CSV.

### AG News

Dataset de clasificación de noticias en cuatro categorías: World, Sports, Business y Sci/Tech. Se descargan directamente los archivos JSONL de entrenamiento y prueba del repositorio `sh0416/ag_news`.

### Digit Recognizer

Dataset basado en imágenes de dígitos manuscritos de 28 × 28 píxeles, distribuido mediante la competición Digit Recognizer de Kaggle. Se descargan los tres archivos originales de la competición: entrenamiento, prueba y ejemplo de envío.

**Requisito:** Kaggle CLI y un token API válido. Además, la cuenta debe tener acceso a la competición. La descarga puede estar sujeta a las condiciones de uso de Kaggle.

## Descarga automática

```bash
chmod +x scripts/download_datasets.sh
./scripts/download_datasets.sh

```

El script crea `datasets/` y sus subdirectorios, descarga los archivos, descomprime Digit Recognizer y comprueba que todos los archivos esperados existan y no estén vacíos.

### Configuración de Kaggle

1. Inicia sesión en [Kaggle](https://www.kaggle.com/).
2. Abre [Settings → API](https://www.kaggle.com/settings/api).
3. Genera un API Token y cópialo de inmediato (solo se muestra una vez; puedes generar uno nuevo si lo necesitas).
4. Configúralo en Linux guardándolo en `~/.kaggle/access_token` o exportando la variable de entorno `KAGGLE_API_TOKEN`:

```bash
mkdir -p ~/.kaggle && echo <TU_API_TOKEN> > ~/.kaggle/access_token && chmod 600 ~/.kaggle/access_token

```

O bien en tu sesión / entorno:

```bash
export KAGGLE_API_TOKEN=<TU_API_TOKEN>

```

5. Comprueba que puedes acceder a [Digit Recognizer](https://www.kaggle.com/competitions/digit-recognizer/data).

No incluyas tu token ni `~/.kaggle/access_token` en el repositorio ni lo compartas: contiene credenciales privadas.

## Estructura resultante

```text
datasets/
├── ag-news/
│   ├── ag-news-test.jsonl
│   └── ag-news-train.jsonl
├── auto-mpg/
│   └── auto-mpg.csv
├── digit-recognizer/
│   ├── digit-recognizer-sample_submission.csv
│   ├── digit-recognizer-test.csv
│   └── digit-recognizer-train.csv
└── spotify-tracks/
    └── spotify-tracks.csv

```
