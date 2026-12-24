# brigada

One small controller that runs GitHub Actions jobs on Kubernetes. It takes jobs for a list of repositories itself and
creates one pod per job, sized for that job. There are no listener pods, no idle runner pods and no custom resources.

**Status:** in development, not ready for use.

The name is Russian _бригада_, a work crew.

## Licence

[MIT](LICENSE)
