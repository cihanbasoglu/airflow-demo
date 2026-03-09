FROM astrocrpublic.azurecr.io/runtime:3.1-13

USER root
RUN pip install duckdb pandas

USER astro