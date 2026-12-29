from millrace import StatelessPipeline
from normalize import Normalize
from scale import Scale


def clean():
    return (StatelessPipeline("clean-readings")
            .then(Normalize("normalize")).named("Clean keys").output("readings.clean")
            .then(Scale("scale")).named("Scale readings").output("readings.scaled"))
