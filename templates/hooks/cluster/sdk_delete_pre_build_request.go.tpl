	if clusterDeleting(r) {
		return waitWhileDeleting(r)
	}
