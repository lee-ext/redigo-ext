module github.com/lee-ext/redigo-ext

go 1.27.0

require github.com/stretchr/testify v1.12.1

require go.yaml.in/yaml/v3 v3.0.6 // indirect

retract (
	v2.0.0+incompatible // Old development version not maintained or published.
	v1.8.10 // Incorrect version tag for feature.
	v0.0.0-do-not-use // Never used only present due to lack of retract.
)
