#!/bin/bash
apk add zip

my_bucket=nba-nbo-use-cases-repo-code-refactor-clem

zip -r needed.zip stages/ pipelines/ common/ data_preparation/ entities/
gsutil -m rsync $* -r -d $(pwd) gs://$my_bucket/
