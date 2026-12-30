TEX = informe.tex

all: informe.pdf

informe.pdf: $(TEX)
	lualatex -interaction=nonstopmode -halt-on-error $(TEX)
	lualatex -interaction=nonstopmode -halt-on-error $(TEX)

clean:
	rm -f *.aux *.log *.toc *.out

.PHONY: all clean
