package main

import (
	"context"
	"fmt"
	"net"
	"net/http"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func newKubernetesClient() (kubernetes.Interface, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		cfg, err = clientcmd.BuildConfigFromFlags("", "")
	}
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(cfg)
}

func podIDForRequest(ctx context.Context, cs kubernetes.Interface, r *http.Request) (string, error) {
	ip, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		ip = r.RemoteAddr
	}

	pods, err := cs.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", err
	}
	for _, pod := range pods.Items {
		matches := pod.Status.PodIP == ip
		for _, podIP := range pod.Status.PodIPs {
			matches = matches || podIP.IP == ip
		}
		if !matches {
			continue
		}
		if pod.UID == "" {
			return "", fmt.Errorf("pod %s/%s has no UID", pod.Namespace, pod.Name)
		}
		return string(pod.UID), nil
	}
	return "", fmt.Errorf("no pod found for IP %q", ip)
}
