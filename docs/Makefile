.DEFAULT_GOAL := update-diagrams

ASSETS_DIR := _assets
SOURCES := $(wildcard $(ASSETS_DIR)/*.d2)
DIAGRAMS := $(SOURCES:.d2=.svg)
D2_FLAGS := --layout elk --theme 7 --dark-theme 200

.PHONY: install-d2 update-diagrams

install-d2:
	cargo install d2-rs --version 0.1.14 --locked

update-diagrams: $(DIAGRAMS)

$(ASSETS_DIR)/%.svg: $(ASSETS_DIR)/%.d2
	d2-rs $(D2_FLAGS) $< $@
