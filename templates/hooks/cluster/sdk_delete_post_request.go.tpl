	err = deleteOptionsHint(r.ko.GetAnnotations(), err)
	if err == nil {
		return waitWhileDeleting(r)
	}
