from pandas import DataFrame
from sklearn.datasets import load_iris
from sklearn.tree import DecisionTreeClassifier
from sklearn2pmml import sklearn2pmml
from sklearn2pmml.pipeline import PMMLPipeline

import numpy

def store_csv(df, name):
	df.to_csv(name + ".csv", index = False, na_rep = "NaN")

def store_pmml(pipeline, name):
	sklearn2pmml(pipeline, name + ".pmml")

iris = load_iris()

iris_X = DataFrame(iris.data, columns = ["Sepal.Length", "Sepal.Width", "Petal.Length", "Petal.Width"])
iris_y = DataFrame(iris.target_names[iris.target], columns = ["Species"])["Species"]

def build_iris(classifier, name, **pmml_options):
	pipeline = PMMLPipeline([
		("classifier", classifier)
	])
	pipeline.fit(iris_X, iris_y)
	pipeline.configure(**pmml_options)
	store_pmml(pipeline, name)

build_iris(DecisionTreeClassifier(max_depth = 2, random_state = 15), "DecisionTreeIris", compact = False)

store_csv(iris_X, "Iris")

iris_invalid_X = iris_X.copy()
iris_invalid_X.iloc[[0, 50, 100], :] = numpy.nan

store_csv(iris_invalid_X, "IrisInvalid")
