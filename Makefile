.PHONY: default clean install generate-docs publish-docs image-check image-checks test-image-checks slim-core slim-extras
ENVIRONMENT_NAME=venv
DOCS_IN_PATH=./docs
DOCS_OUT_PATH=./docs/build
VERSION=local
# swagger-ui-dist 4.5.0 as served by unpkg and cdn.jsdelivr.net (identical bytes)
SWAGGER_UI_BUNDLE_SHA256=baddf79c44d4c934dd6a5a465baed050a1c6dd12c1bc801c2e4b1e729e4da4a8
SWAGGER_UI_CSS_SHA256=7f40ecf1323f1faad1f4c6f3c3fd92478cc3135eeccb3a8861d3acad6b61f285

default:
	@echo "Read the readme"

clean:
	rm -rf $(ENVIRONMENT_NAME) $(DOCS_OUT_PATH)

install: clean
	virtualenv $(ENVIRONMENT_NAME); \
	. $(ENVIRONMENT_NAME)/bin/activate; \
	pip install -r requirements.txt -r requirements-dev.txt;

generate-docs: install
	. $(ENVIRONMENT_NAME)/bin/activate; \
	mkdir -p $(DOCS_OUT_PATH)/js; \
	mkdir -p $(DOCS_OUT_PATH)/css; \
	mkdir -p $(DOCS_OUT_PATH)/img; \
	cp $(DOCS_IN_PATH)/index.html $(DOCS_OUT_PATH); \
	cp $(DOCS_IN_PATH)/js/* $(DOCS_OUT_PATH)/js; \
	cp $(DOCS_IN_PATH)/css/* $(DOCS_OUT_PATH)/css; \
	cp $(DOCS_IN_PATH)/img/* $(DOCS_OUT_PATH)/img; \
	sed -r "s/_version_/${VERSION}/" $(DOCS_IN_PATH)/swagger_template.json > $(DOCS_IN_PATH)/swagger_template_updated.json; \
	flaskswagger apollo.interfaces.generic.main:app --out-dir $(DOCS_OUT_PATH) --template $(DOCS_IN_PATH)/swagger_template_updated.json; \
	curl -fsSL https://unpkg.com/swagger-ui-dist@4.5.0/swagger-ui-bundle.js > $(DOCS_OUT_PATH)/js/swagger-ui-bundle.js; \
	curl -fsSL https://unpkg.com/swagger-ui-dist@4.5.0/swagger-ui.css > $(DOCS_OUT_PATH)/css/swagger-ui.css; \
	echo "$(SWAGGER_UI_BUNDLE_SHA256)  $(DOCS_OUT_PATH)/js/swagger-ui-bundle.js" | (sha256sum -c - || shasum -a 256 -c -); \
	echo "$(SWAGGER_UI_CSS_SHA256)  $(DOCS_OUT_PATH)/css/swagger-ui.css" | (sha256sum -c - || shasum -a 256 -c -)

publish-docs: generate-docs
	aws s3 cp $(DOCS_OUT_PATH)/ s3://${APOLLO_DOCS_BUCKET} --recursive
	AWS_MAX_ATTEMPTS=10 aws cloudfront create-invalidation --distribution-id=${APOLLO_DOCS_CLOUDFRONT_DIST} --paths "/*" --no-cli-pager

# Image contract checks (docs/image-contract-tests.md). Builds one shipped image for
# linux/amd64 and runs the same checks CI runs: make image-check TARGET=lambda
# MCD_INTEGRATIONS selects the integrations the image ships (docs/custom-images.md):
# make image-check TARGET=lambda MCD_INTEGRATIONS=snowflake
# A slim proxied image also needs MCD_CLOUD (aws, gcp, azure or none):
# make image-check TARGET=proxied MCD_INTEGRATIONS=oracle MCD_CLOUD=aws
# TARGET=generic, the proxied target's old name, still works.
# The local build reports version 0.0.0-local, build 1: a selection must have a positive build
# number (docs/custom-images.md); 1 is a stand-in, never a release's.
# IMAGE checks an image you already built, without building:
# make image-check TARGET=lambda IMAGE=my-agent:lambda
IMAGE_TARGETS=proxied cloudrun lambda azure
TARGET?=proxied
# Only values given on make's command line count: MCD_INTEGRATIONS is also the agent's run-time
# variable and IMAGE a common one, so an exported value (even with make -e) must not turn the
# full checks into slim ones or check another image.
ifneq ($(origin MCD_INTEGRATIONS),command line)
override MCD_INTEGRATIONS:=all
endif
ifneq ($(origin IMAGE),command line)
override IMAGE:=
endif
ifneq ($(origin MCD_CLOUD),command line)
override MCD_CLOUD:=
endif
# A tag of this run's own, so runs sharing a Docker daemon don't overwrite each other's image.
ifneq ($(filter image-check,$(MAKECMDGOALS)),)
CHECK_TAG:=apollo-check:$(TARGET)-$(shell date +%Y%m%d%H%M%S)-$(shell echo $$$$)
endif
image-check:
ifeq ($(IMAGE),)
	docker buildx build --platform linux/amd64 --target $(TARGET) \
		--build-arg code_version=0.0.0-local --build-arg build_number=1 \
		--build-arg MCD_INTEGRATIONS="$(MCD_INTEGRATIONS)" --build-arg MCD_CLOUD="$(MCD_CLOUD)" \
		--tag $(CHECK_TAG) --load .
	python3 scripts/image_checks/check_image.py --target $(TARGET) --image $(CHECK_TAG) \
		--expected-version 0.0.0-local,1
	@echo "checked $(CHECK_TAG); remove it with: docker rmi $(CHECK_TAG)"
else
	python3 scripts/image_checks/check_image.py --target $(TARGET) --image $(IMAGE)
endif

image-checks:
	@for t in $(IMAGE_TARGETS); do $(MAKE) image-check TARGET=$$t IMAGE= || exit 1; done

test-image-checks:
	python3 -m pytest -p no:cacheprovider --noconftest tests/test_image_checks.py tests/test_image_checks_pipeline.py \
		tests/test_image_checks_selection.py tests/test_image_checks_slim.py \
		tests/test_image_checks_system_packages.py tests/test_image_checks_harness.py

# Slim install checks (docs/slim-builds-ci.md), the commands of the slim-core and slim-extras CI
# jobs: fresh venvs under /tmp/slim-venvs, no Docker. Python 3.13 on Linux matches CI.
# make slim-core
# make slim-extras SLIM_INTEGRATIONS="snowflake postgres"   (empty: every integration in the manifest)
SLIM_INTEGRATIONS?=
slim-core:
	scripts/slim_checks/run.sh core

slim-extras:
	scripts/slim_checks/run.sh extras $(SLIM_INTEGRATIONS)

# Customer test harness, stage 1 (docs/image-harness.md): checks an image you built, locally.
# make harness IMAGE=my-agent:proxied TARGET=proxied INTEGRATIONS=snowflake CONNECTIONS=connections.json
.PHONY: harness
harness:
	python3 scripts/harness/check_agent_image.py --image "$(IMAGE)" --target "$(TARGET)" \
		$(if $(INTEGRATIONS),--integrations "$(INTEGRATIONS)") \
		$(if $(CONNECTIONS),--connections "$(CONNECTIONS)") $(HARNESS_ARGS)

# Customer test harness, stage 2 (docs/image-harness.md): Monte Carlo's own validations.
# API key from MCD_API_ID / MCD_API_TOKEN, never an argument.
# make harness-stage2 HARNESS2_ARGS="test-agent --image my-agent:generic --validations v.json --dry-run"
.PHONY: harness-stage2
harness-stage2:
	python3 scripts/harness/validate_with_monte_carlo.py $(HARNESS2_ARGS)
