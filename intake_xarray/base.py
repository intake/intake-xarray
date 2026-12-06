import inspect

from intake.utils import DictSerialiseMixin


class IntakeXarraySourceAdapter(DictSerialiseMixin):
    container = "xarray"
    name = "xarray"
    version = ""
    _entry = None
    _passed_kwargs = ()

    def to_dask(self):
        if "chunks" not in self.reader.kwargs:
            return self.reader(chunks={}).read()
        else:
            return self.reader.read()

    def configure_new(self, **kwargs):
        """Create a new source with altered arguments or user parameters."""
        if not kwargs:
            return self
        if self._entry is not None:
            kw = dict(getattr(self, "_user_kwargs", {}))
            for k, v in self._captured_init_kwargs.items():
                if k in self._passed_kwargs and k not in kw:
                    kw[k] = v
            kw.update(kwargs)
            obj = self._entry(**kw)
            obj._entry = self._entry
            obj._user_kwargs = kw
            return obj

        sig = inspect.signature(self.__init__)
        bound = sig.bind(
            *self._captured_init_args, **self._captured_init_kwargs
        )
        args = []
        kw = {}
        for name, param in sig.parameters.items():
            if param.kind == inspect.Parameter.VAR_POSITIONAL:
                args.extend(bound.arguments.get(name, ()))
            elif param.kind == inspect.Parameter.VAR_KEYWORD:
                kw.update(bound.arguments.get(name, {}))
            elif name in bound.arguments:
                kw[name] = bound.arguments[name]
        kw.update(kwargs)
        return type(self)(*args, **kw)

    __call__ = get = configure_new

    def read(self):
        return self.reader(chunks=None).read()

    discover = read

    read_chunked = to_dask
