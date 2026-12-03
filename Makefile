.PHONY: demo parquet verify stop lint

demo:
	bash scripts/demo.sh csv
parquet:
	bash scripts/demo.sh parquet
verify:
	docker compose run --rm tools verify $${EXPECTED_COPIES:-1}
stop:
	docker compose down
lint:
	@for f in publish-csv publish-parquet consume-local consume-s3; do docker compose run --rm publish-csv lint /pipelines/$$f.yaml || exit; done
