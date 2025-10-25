#!/bin/bash

gsutil -m rsync $* -r -d  $(pwd) gs://nba-nbo-use-cases-repo-develop/
