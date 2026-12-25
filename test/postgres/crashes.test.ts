import { crashes } from '../contract/crashes';
import { on } from '../support/brokers';

on('postgres', crashes);
